import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from core import CoreError, MikroTikCore, ROUTER_BASE_FEE_PER_USER


class ManualSyncTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.core = MikroTikCore(str(Path(self.temp.name) / 'test.db'))
        self.router_id = self.core.add_router('Test', '100.64.16.2', 8728, 'user', 'pass')
        self.router = self.core.get_router(self.router_id)

    def source(self, names):
        return dict(router=self.router, user_names=names, profile_by_name={}, online_names=set())

    def snapshot(self):
        with self.core._db() as conn:
            return (
                [tuple(row) for row in conn.execute('SELECT * FROM payment_state')],
                tuple(conn.execute('SELECT monthly_fee, billing_updated_at FROM routers').fetchone()),
            )

    def test_sync_updates_users_and_fee_and_preserves_existing_payment(self):
        with patch.object(self.core, '_collect_payment_user_sources', return_value=self.source(['alice'])):
            self.core._sync_router_billing_data(self.router_id)
        with self.core._db() as conn:
            conn.execute("UPDATE payment_state SET monthly_fee=150000, paid_until_month='2026-12'")
        with patch.object(self.core, '_collect_payment_user_sources', return_value=self.source(['alice', 'bob'])):
            result = self.core._sync_router_billing_data(self.router_id)
        self.assertEqual(result['monthly_fee'], 2 * ROUTER_BASE_FEE_PER_USER)
        with self.core._db() as conn:
            row = conn.execute("SELECT monthly_fee, paid_until_month FROM payment_state WHERE secret_name='alice'").fetchone()
            self.assertEqual(tuple(row), (150000, '2026-12'))
        before = self.snapshot()
        with patch.object(self.core, '_collect_payment_user_sources', side_effect=CoreError('offline')):
            with self.assertRaises(CoreError):
                self.core._sync_router_billing_data(self.router_id)
        self.assertEqual(self.snapshot(), before)

    def test_login_and_payment_read_do_not_sync(self):
        before = self.snapshot()
        api = MagicMock()
        api.get_resource.return_value.get.return_value = [{'name': 'Test'}]
        with patch.object(self.core, '_api_with_credentials') as connection:
            connection.return_value.__enter__.return_value = api
            with patch.object(self.core, '_collect_payment_user_sources', side_effect=AssertionError('unexpected sync')):
                self.core.login_owner_and_sync_router_credentials(self.router_id, 'user', 'pass')
        with patch.object(self.core, '_collect_payment_user_sources', return_value=self.source(['new-user'])):
            self.assertEqual(self.core.list_payments(self.router_id), [])
        self.assertEqual(self.snapshot(), before)

    def test_admin_route_requires_auth_and_csrf(self):
        # Avoid opening the real application database during import.
        with patch('core.MikroTikCore', return_value=self.core):
            import main
        with patch.object(main, 'core', self.core):
            client = main.app.test_client()
            self.assertEqual(client.post('/routers/sync').status_code, 401)
            with client.session_transaction() as session:
                session['admin_logged_in'] = True
                session['_form_csrf_token'] = 'test-token'
            with patch.object(self.core, 'sync_router_data') as sync:
                client.post('/routers/sync', data={'router_id': self.router_id})
                sync.assert_not_called()
            with patch.object(self.core, 'sync_router_data', return_value=dict(label='Test', old_ip='100.64.16.2', ip='100.64.16.2', nat_changed=0, billing_synced=True, user_count=1, monthly_fee=500, warnings=[])) as sync:
                response = client.post('/routers/sync', data={'router_id': self.router_id, '_csrf_token': 'test-token'})
                self.assertEqual(response.status_code, 302)
                sync.assert_called_once_with(self.router_id)
            with patch.object(self.core, 'run_hourly_router_billing_check'):
                page = client.get('/administrator')
                self.assertEqual(page.status_code, 200)
                self.assertIn(b'Sinkron Data', page.data)


if __name__ == '__main__':
    unittest.main()
