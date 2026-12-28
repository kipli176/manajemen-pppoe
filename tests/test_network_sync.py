import copy
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from core import CoreError, MikroTikCore
from network_sync import nat_rule_conflicts


class NetworkSyncTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.core = MikroTikCore(str(Path(temp.name) / 'test.db'))
        self.router_id = self.core.add_router('Test', '10.168.0.2', 8728, 'api', 'pass', l2tp_username='billing_test')
        self.active = [{'.id': '*A', 'name': 'billing_test', 'service': 'l2tp', 'address': '10.168.0.2'}]
        self.secrets = [{'.id': '*S', 'name': 'billing_test', 'service': 'l2tp',
                         'local-address': '10.168.0.1', 'remote-address': '10.168.0.2'}]
        self.rules = [dict(zip(('.id', 'comment', 'dst-port', 'to-ports'), values),
                           chain='dstnat', action='dst-nat', protocol='tcp', disabled='false',
                           **{'to-addresses': '10.168.0.2', 'hotspot': ''}) for values in (
            ('*1', 'auto-webfig pop=Test ip=10.168.0.2', '6002', '80'),
            ('*2', 'auto-winbox pop=Test ip=10.168.0.2', '7002', '8291'))]
        self.mutations = []
        self.fail_at = None
        self.fail_reads = False
        self.silent_write = False
        self.reconnect = True
        self.original = copy.deepcopy(self.rules)
        self.original_secrets = copy.deepcopy(self.secrets)
        self.addCleanup(patch.stopall)
        patch('network_sync.time.sleep').start()
        patch('core.ROS7_L2TP_REMOTE_NETWORK', '100.64.16.0/24').start()
        patch('core.ROS7_L2TP_LOCAL_ADDRESS', '100.64.16.1').start()
        patch('core.ROS7_WEBFIG_PORT_PREFIX', 6000).start()
        patch('core.ROS7_WINBOX_PORT_PREFIX', 7000).start()

    def rest(self, method, path, query=None, payload=None):
        if method == 'GET':
            if self.fail_reads:
                raise CoreError('offline')
            return copy.deepcopy({'/ppp/active': self.active, '/ppp/secret': self.secrets, '/ip/firewall/nat': self.rules}[path])
        self.mutations.append((method, path, payload))
        if self.fail_at == len(self.mutations):
            raise CoreError('injected failure')
        if self.silent_write:
            return {}
        if method == 'PATCH':
            rows = self.secrets if path.startswith('/ppp/secret/') else self.rules
            row = next(r for r in rows if r['.id'] == path.split('/')[-1])
            row.update(payload)
            return copy.deepcopy(row)
        if method == 'PUT':
            row = {'.id': '*new' + str(len(self.rules)), **payload}
            self.rules.append(row)
            return copy.deepcopy(row)
        if method == 'DELETE':
            if path.startswith('/ppp/active/'):
                row = next(r for r in self.active if r['.id'] == path.split('/')[-1])
                self.active.remove(row)
                if self.reconnect:
                    self.active.append({**row, '.id': '*reconnected', 'address': self.secrets[0]['remote-address']})
            else:
                self.rules[:] = [r for r in self.rules if r['.id'] != path.split('/')[-1]]
            return {}
        raise AssertionError(method)

    def sync(self):
        with patch.object(self.core, '_ros7_rest_request', side_effect=self.rest):
            return self.core.sync_router_network(self.router_id)

    def test_allocates_from_env_updates_all_and_is_idempotent(self):
        result = self.sync()
        self.assertEqual(result['source'], 'allocated')
        self.assertEqual(self.core.get_router(self.router_id).ip, '100.64.16.2')
        self.assertEqual(self.secrets[0]['remote-address'], '100.64.16.2')
        self.assertEqual(self.secrets[0]['local-address'], '100.64.16.1')
        self.assertEqual([r['to-addresses'] for r in self.rules], ['100.64.16.2'] * 2)
        self.assertEqual(self.active[0]['address'], '100.64.16.2')
        self.assertFalse(result['connection_pending'])
        self.mutations.clear()
        self.assertEqual(self.sync()['nat_changed'], 0)
        self.assertEqual(self.mutations, [])

    def test_skips_ips_used_in_database_active_secret_and_nat(self):
        self.core.add_router('Other', '100.64.16.2', 8728, 'api', 'pass')
        self.active.append({'.id': '*B', 'name': 'other', 'service': 'l2tp', 'address': '100.64.16.3'})
        self.secrets.append({'.id': '*T', 'name': 'another', 'service': 'l2tp', 'remote-address': '100.64.16.4'})
        self.rules.append({'.id': '*N', 'chain': 'srcnat', 'to-addresses': '100.64.16.5'})
        self.assertEqual(self.sync()['ip'], '100.64.16.6')
        self.assertEqual([r['dst-port'] for r in self.rules[:2]], ['6006', '7006'])
        self.assertEqual(self.active[1]['address'], '100.64.16.6')
        self.assertTrue(any(r['name'] == 'other' and r['address'] == '100.64.16.3' for r in self.active))

    def test_offline_allocates_and_creates_missing_nat(self):
        self.active = []
        self.rules = []
        result = self.sync()
        self.assertEqual(result['ip'], '100.64.16.2')
        self.assertTrue(result['connection_pending'])
        self.assertEqual(len(self.rules), 2)

    def test_failure_restores_secret_nat_and_database(self):
        self.fail_at = 3
        with self.assertRaises(CoreError):
            self.sync()
        self.assertEqual(self.rules, self.original)
        self.assertEqual(self.secrets, self.original_secrets)
        self.assertEqual(self.core.get_router(self.router_id).ip, '10.168.0.2')
        self.assertFalse(any(path.startswith('/ppp/active/') for _, path, _ in self.mutations))

    def test_failed_creation_removes_first_created_rule(self):
        self.rules = []
        self.fail_at = 3
        with self.assertRaises(CoreError):
            self.sync()
        self.assertEqual(self.rules, [])
        self.assertEqual(self.secrets, self.original_secrets)

    def test_port_collision_allocates_persistent_fallback(self):
        other = {'.id': '*X', 'chain': 'dstnat', 'protocol': 'tcp', 'dst-port': '7000-7100'}
        self.rules.append(other)
        result = self.sync()
        self.assertEqual(result['winbox_port'], 7101)
        self.assertEqual(self.core._calc_winbox_port_from_router_ip(result['ip']), 7101)
        self.assertTrue(self.core._build_winbox_endpoint_from_router_ip(result['ip']).endswith(':7101'))
        self.mutations.clear()
        self.assertEqual(self.sync()['winbox_port'], 7101)
        self.assertEqual(self.mutations, [])
        self.assertEqual(self.rules[-1], other)

    def test_hotspot_jump_does_not_overlap_remote_management(self):
        jump = {'.id': '*ED', 'chain': 'dstnat', 'action': 'jump',
                'hotspot': 'from-client', 'jump-target': 'hotspot'}
        self.rules = [copy.deepcopy(jump)]
        result = self.sync()
        self.assertEqual(result['nat_changed'], 2)
        self.assertEqual(self.rules[0], jump)
        self.assertTrue(all(r['hotspot'] == '!from-client' for r in self.rules[1:]))

    def test_fallback_skips_database_ports_even_without_nat(self):
        other = self.core.add_router('Other', '100.64.16.20', 8728, 'api', 'pass')
        with self.core._db() as conn:
            conn.execute('UPDATE routers SET webfig_port=6002, winbox_port=7002 WHERE id=?', (other,))
        result = self.sync()
        self.assertEqual(result['webfig_port'], 6003)
        self.assertEqual(result['winbox_port'], 7003)

    def test_hotspot_dummy_does_not_block_recreating_managed_nat(self):
        dummy = {'.id': '*ED', 'chain': 'dstnat', 'action': 'passthrough',
                 'dynamic': 'true', 'comment': 'special dummy rule to show fasttrack counters'}
        self.rules = [copy.deepcopy(dummy)]
        self.assertEqual(self.sync()['nat_changed'], 2)
        self.assertEqual(self.rules[0], dummy)
        self.assertEqual(len(self.rules), 3)

    def test_disabled_rule_does_not_block_sync(self):
        self.rules.append({'.id': '*ED', 'chain': 'dstnat', 'action': 'dst-nat',
                           'protocol': 'tcp', 'dst-port': '6002', 'disabled': 'true'})
        self.assertEqual(self.sync()['ip'], '100.64.16.2')

    def test_real_catch_all_remains_blocked_with_diagnostics(self):
        self.rules.append({'.id': '*ED', 'chain': 'dstnat', 'action': 'redirect',
                           'protocol': 'tcp', 'comment': 'Catch-all'})
        with self.assertRaises(CoreError) as error:
            self.sync()
        message = str(error.exception)
        for detail in ('*ED', 'action=redirect', 'dst-port=semua port', 'comment=Catch-all'):
            self.assertIn(detail, message)
        self.assertNotIn('Sinkronisasi gagal:', message)
        self.assertEqual(self.mutations, [])

    def test_exhausted_subnet_and_read_failure_make_no_changes(self):
        self.core.add_router('Other', '100.64.16.2', 8728, 'api', 'pass')
        with patch('core.ROS7_L2TP_REMOTE_NETWORK', '100.64.16.0/30'), self.assertRaisesRegex(CoreError, 'Tidak ada IP'):
            self.sync()
        self.fail_reads = True
        with self.assertRaises(CoreError):
            self.sync()
        self.assertEqual(self.mutations, [])

    def test_missing_secret_makes_no_changes(self):
        self.secrets = []
        with self.assertRaises(CoreError):
            self.sync()
        self.assertEqual(self.mutations, [])

    def test_verification_failure_keeps_database_ip(self):
        self.silent_write = True
        with self.assertRaisesRegex(CoreError, 'Verifikasi secret'):
            self.sync()
        self.assertEqual(self.core.get_router(self.router_id).ip, '10.168.0.2')

    def test_reconnect_failure_keeps_committed_configuration(self):
        self.fail_at = 4
        result = self.sync()
        self.assertTrue(result['warnings'])
        self.assertTrue(result['connection_pending'])
        self.assertEqual(self.core.get_router(self.router_id).ip, '100.64.16.2')
        self.assertEqual(self.secrets[0]['remote-address'], '100.64.16.2')

    def test_unified_sync_migrates_then_updates_billing(self):
        source = dict(router=self.core.get_router(self.router_id), user_names=['alice'])
        with patch.object(self.core, '_ros7_rest_request', side_effect=self.rest), \
             patch.object(self.core, '_collect_payment_user_sources', return_value=source):
            result = self.core.sync_router_data(self.router_id)
        self.assertTrue(result['billing_synced'])
        self.assertEqual(result['monthly_fee'], 500)
        self.assertEqual(result['ip'], '100.64.16.2')

    def test_pending_connection_preserves_billing(self):
        self.reconnect = False
        with self.core._db() as conn:
            conn.execute('UPDATE routers SET monthly_fee=1000 WHERE id=?', (self.router_id,))
        with patch.object(self.core, '_ros7_rest_request', side_effect=self.rest), \
             patch.object(self.core, '_collect_payment_user_sources') as collect:
            result = self.core.sync_router_data(self.router_id)
            collect.assert_not_called()
        self.assertFalse(result['billing_synced'])
        self.assertTrue(result['warnings'])
        with self.core._db() as conn:
            self.assertEqual(conn.execute('SELECT monthly_fee FROM routers WHERE id=?', (self.router_id,)).fetchone()[0], 1000)

    def test_admin_has_one_sync_button_and_protects_route(self):
        with patch('core.MikroTikCore', return_value=self.core):
            import main
        with patch.object(main, 'core', self.core), patch.object(self.core, '_ros7_rest_request', side_effect=self.rest), \
             patch.object(self.core, '_collect_payment_user_sources', side_effect=CoreError('api unavailable')):
            client = main.app.test_client()
            self.assertEqual(client.post('/routers/sync').status_code, 401)
            with client.session_transaction() as session:
                session['admin_logged_in'] = True
                session['_form_csrf_token'] = 'token'
            client.post('/routers/sync', data={'router_id': self.router_id})
            self.assertEqual(self.mutations, [])
            client.post('/routers/sync', data={'router_id': self.router_id, '_csrf_token': 'token'})
            self.assertEqual(self.core.get_router(self.router_id).ip, '100.64.16.2')
            with patch.object(self.core, 'run_hourly_router_billing_check'):
                page = client.get('/administrator')
                self.assertEqual(page.status_code, 200)
                self.assertEqual(page.data.count(b'>Sinkron Data</button>'), 1)
                self.assertNotIn(b'sync-network', page.data)
                self.assertNotIn(b'>Sinkron Tagihan</button>', page.data)
            with client.session_transaction() as session:
                # The template consumed the flash messages on GET.
                self.assertNotIn('index_error', session)


class HomeStatusTests(unittest.TestCase):
    def test_home_uses_live_l2tp_status_not_saved_api_credentials(self):
        with patch('core.MikroTikCore', return_value=object()):
            import main
        rows = [
            {'id': 1, 'has_router_auth': 1, 'label': 'connected'},
            {'id': 2, 'has_router_auth': 1, 'label': 'offline'},
            {'id': 3, 'has_router_auth': 0, 'label': 'connected-without-api-auth'},
        ]
        statuses = {
            1: {'is_online': True, 'active_address': '100.64.16.2', 'active_uptime': '2h'},
            2: {'is_online': False},
            3: {'is_online': True, 'active_address': '100.64.16.4', 'active_uptime': '5m'},
        }
        with patch.object(main.core, 'list_routers', return_value=rows), \
             patch.object(main.core, 'get_router_l2tp_status', side_effect=lambda router_id: statuses[router_id]):
            result = main._home_router_rows()
        self.assertEqual([r['is_online'] for r in result], [True, False, True])
        self.assertEqual([r['status_label'] for r in result], ['Online', 'Offline', 'Online'])
        self.assertEqual(result[0]['active_address'], '100.64.16.2')

    def test_rest_failure_means_offline_on_home(self):
        with patch('core.MikroTikCore', return_value=object()):
            import main
        rows = [{'id': 1, 'has_router_auth': 1, 'label': 'uncertain'}]
        with patch.object(main.core, 'list_routers', return_value=rows), \
             patch.object(main.core, 'get_router_l2tp_status', side_effect=CoreError('timeout')):
            result = main._home_router_rows()
        self.assertFalse(result[0]['is_online'])
        self.assertEqual(result[0]['status_label'], 'Offline')


class NatConflictTests(unittest.TestCase):
    def test_non_intercepting_rules(self):
        for extra in ({'disabled': 'true'}, {'disabled': True}, {'invalid': 'true'},
                      {'action': 'passthrough'}, {'action': 'log'},
                      {'protocol': 'udp'}, {'chain': 'srcnat'}):
            with self.subTest(extra=extra):
                rule = {'chain': 'dstnat', 'action': 'dst-nat', **extra}
                self.assertFalse(nat_rule_conflicts(rule, 6013))

    def test_explicit_different_destination_is_not_a_collision(self):
        rule = {'chain': 'dstnat', 'action': 'dst-nat', 'dst-port': '6013', 'dst-address': '192.0.2.1'}
        self.assertFalse(nat_rule_conflicts(rule, 6013, '192.0.2.2'))
        self.assertTrue(nat_rule_conflicts(rule, 6013, '192.0.2.0/24'))
        self.assertTrue(nat_rule_conflicts(rule, 6013))

    def test_real_port_and_catch_all_conflicts(self):
        for action in ('dst-nat', 'redirect', 'netmap', 'accept', 'jump'):
            for ports in ('', '6013', '6000-6020', '80, 6010-6015'):
                with self.subTest(action=action, ports=ports):
                    rule = {'chain': 'dstnat', 'action': action, 'protocol': '6', 'dst-port': ports}
                    self.assertTrue(nat_rule_conflicts(rule, 6013))
        self.assertFalse(nat_rule_conflicts({'chain': 'dstnat', 'action': 'dst-nat', 'dst-port': '80,443'}, 6013))
