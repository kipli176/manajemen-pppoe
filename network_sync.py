"""Allocate L2TP addresses and reconcile secret, managed NAT and the database."""
import ipaddress
import time


NAT_FIELDS = ('.id,chain,action,protocol,dst-port,dst-address,to-addresses,to-ports,'
              'disabled,invalid,dynamic,comment,in-interface,in-interface-list,hotspot,jump-target')


def nat_rule_conflicts(rule, port, destination='', exclude_hotspot_clients=False):
    """Check potential overlap, keeping unknown match conditions conservative."""
    if str(rule.get('disabled', '')).lower() in ('true', 'yes', '1'):
        return False
    if str(rule.get('invalid', '')).lower() in ('true', 'yes', '1'):
        return False
    if rule.get('chain') != 'dstnat':
        return False
    # These actions continue traversal and do not reserve/redirect a port.
    # In particular, RouterOS can expose a dynamic Hotspot dummy passthrough rule.
    if rule.get('action') in ('passthrough', 'log'):
        return False
    if str(rule.get('protocol') or '').lower() not in ('', 'tcp', '6'):
        return False
    if exclude_hotspot_clients and 'from-client' in str(rule.get('hotspot') or '').split(','):
        return False
    rule_destination = str(rule.get('dst-address') or '').strip()
    if destination and rule_destination:
        try:
            if not ipaddress.ip_network(destination, strict=False).overlaps(
                ipaddress.ip_network(rule_destination, strict=False)
            ):
                return False
        except ValueError:
            pass
    spec = str(rule.get('dst-port') or '').strip()
    if not spec:
        # A real catch-all dst-nat/redirect/accept/jump may still intercept traffic.
        return True
    for part in spec.split(','):
        try:
            bounds = part.strip().split('-')
            if len(bounds) not in (1, 2):
                return True
            first, last = int(bounds[0]), int(bounds[-1])
            if not (1 <= first <= last <= 65535):
                return True
            if first <= port <= last:
                return True
        except ValueError:
            return True
    return False


def nat_conflict_detail(rule, port):
    values = {
        'action': rule.get('action') or '(tidak tersedia)',
        'protocol': rule.get('protocol') or 'semua',
        'dst-port': rule.get('dst-port') or 'semua port',
        'dst-address': rule.get('dst-address') or 'semua alamat',
        'to-addresses': rule.get('to-addresses') or '-',
        'to-ports': rule.get('to-ports') or '-',
        'comment': rule.get('comment') or '-',
    }
    for key in ('in-interface', 'in-interface-list', 'hotspot', 'jump-target'):
        if rule.get(key):
            values[key] = rule[key]
    detail = ', '.join(f'{key}={value}' for key, value in values.items())
    return f'Port {port} berpotensi bertabrakan dengan rule NAT {rule.get(".id", "?")}: {detail}'


def sync_router_network(core, router_id, network, local_address, services, dst_address, error_type):
    undo = []

    def read(path, fields):
        result = core._ros7_rest_request('GET', path, query={'.proplist': fields})
        if isinstance(result, dict) and '.id' in result:
            result = [result]
        if not isinstance(result, list) or any(not isinstance(row, dict) for row in result):
            raise error_type(f'Respons {path} tidak valid; sinkronisasi dibatalkan.')
        return result

    def apply(conn):
        router = core.get_router(router_id)
        name = router.l2tp_username.strip()
        if not name:
            raise error_type('Username L2TP router belum tersedia; akun tidak dapat dipetakan.')
        try:
            subnet = ipaddress.IPv4Network(network)
            local = ipaddress.IPv4Address(local_address)
            if local not in subnet or local in (subnet.network_address, subnet.broadcast_address):
                raise ValueError()
        except ValueError as exc:
            raise error_type('Subnet/alamat lokal L2TP dalam .env tidak valid.') from exc
        active = read('/ppp/active', '.id,name,service,address')
        secrets = read('/ppp/secret', '.id,name,service,local-address,remote-address')
        sessions = [r for r in active if r.get('name') == name and r.get('service') == 'l2tp']
        accounts = [r for r in secrets if r.get('name') == name and r.get('service') in ('l2tp', 'any')]
        if len(accounts) != 1 or len(sessions) > 1 or not accounts[0].get('.id'):
            raise error_type('Akun secret L2TP tidak ditemukan atau pemetaan active/secret ambigu.')
        secret = accounts[0]
        others = conn.execute('SELECT ip, l2tp_username FROM routers WHERE id<>?', (router.id,)).fetchall()
        if any(r['ip'] == router.ip or r['l2tp_username'] == name for r in others):
            raise error_type('IP lama atau username L2TP dimiliki lebih dari satu router di database.')
        used = {str(local), str(subnet.network_address), str(subnet.broadcast_address)}
        used.update(str(r['ip']) for r in others)
        used.update(str(r.get('address', '')) for r in active if r.get('name') != name)
        used.update(str(r.get('remote-address', '')) for r in secrets if r.get('name') != name)
        rules = read('/ip/firewall/nat', NAT_FIELDS)
        # Reserve destinations belonging to other rules as well.
        for rule in rules:
            destination = str(rule.get('to-addresses', ''))
            if destination != router.ip:
                used.add(destination)

        def available(value):
            try:
                addr = ipaddress.IPv4Address(value)
                return addr in subnet and str(addr) not in used
            except ValueError:
                return False

        target = router.ip if available(router.ip) else next(
            (str(ip) for ip in subnet.hosts() if str(ip) not in used), None)
        if target is None:
            raise error_type(f'Tidak ada IP L2TP kosong dalam {subnet}.')
        source = 'existing' if target == router.ip else 'allocated'
        plans = []
        reserved_ports = set()
        previous_ports = {kind: [] for kind, _, _ in services}
        for row in conn.execute('SELECT ip, webfig_port, winbox_port FROM routers WHERE id<>?', (router.id,)):
            for kind, calculate, _ in services:
                port = int(row[kind + '_port'] or calculate(row['ip']))
                previous_ports[kind].append(port)
                reserved_ports.add(port)
        saved_ports = conn.execute('SELECT webfig_port, winbox_port FROM routers WHERE id=?', (router.id,)).fetchone()

        def normalized(key, value):
            if key == 'disabled':
                return 'yes' if str(value).lower() in ('true', 'yes', '1') else 'no'
            return str(value)

        for kind, port_function, to_port in services:
            old_port = port_function(router.ip)
            new_port = int(saved_ports[kind + '_port'] or port_function(target))
            marker = f'auto-{kind} '
            owned = [r for r in rules if
                     str(r.get('comment', '')).startswith(marker)
                     and r.get('chain') == 'dstnat' and r.get('action') == 'dst-nat'
                     and r.get('protocol') == 'tcp'
                     and r.get('to-addresses') in (router.ip, target)
                     and str(r.get('dst-port')) in (str(old_port), str(new_port))]
            if len(owned) > 1:
                raise error_type(f'Rule NAT {kind} ganda; rapikan rule sebelum sinkronisasi.')
            current = owned[0] if owned else None
            effective_destination = dst_address or (current or {}).get('dst-address', '')
            def conflicts(port):
                return [rule for rule in rules if rule is not current and
                        nat_rule_conflicts(rule, port, effective_destination, exclude_hotspot_clients=True)]
            blocking = conflicts(new_port)
            if blocking or new_port in reserved_ports:
                # A catch-all cannot be solved by incrementing ports.
                catch_all = next((r for r in blocking if not str(r.get('dst-port') or '').strip()), None)
                if catch_all:
                    raise error_type(nat_conflict_detail(catch_all, new_port))
                start = max([new_port] + previous_ports[kind]) + 1
                new_port = next((port for port in range(start, 65536)
                                 if port not in reserved_ports and not conflicts(port)), None)
                if new_port is None:
                    raise error_type(f'Tidak tersedia port NAT kosong untuk {kind}.')
            reserved_ports.add(new_port)
            desired = {
                'chain': 'dstnat', 'action': 'dst-nat', 'protocol': 'tcp',
                'dst-port': str(new_port), 'to-addresses': target, 'to-ports': str(to_port),
                'disabled': 'no', 'comment': f'auto-{kind} pop={router.label} ip={target}',
                'hotspot': '!from-client',
            }
            if dst_address:
                ipaddress.IPv4Address(dst_address)
                desired['dst-address'] = dst_address
            if current and not current.get('.id'):
                raise error_type('ID rule NAT tidak tersedia.')
            # Keep any existing destination address restriction when no override is configured.
            plans.append((current, desired))
        if plans[0][1]['dst-port'] == plans[1][1]['dst-port']:
            raise error_type('Port WebFig dan Winbox tidak boleh sama.')


        changed = 0
        desired_secret = {'local-address': str(local), 'remote-address': target}
        secret_changes = {k: v for k, v in desired_secret.items() if str(secret.get(k, '')) != v}
        if secret_changes:
            path = '/ppp/secret/' + secret['.id']
            undo.append(('PATCH', path, {k: secret.get(k, '') for k in secret_changes}))
            core._ros7_rest_request('PATCH', path, payload=secret_changes)
        for current, desired in plans:
            if current:
                changes = {k: v for k, v in desired.items() if normalized(k, current.get(k, '')) != v}
                if not changes:
                    continue
                path = '/ip/firewall/nat/' + current['.id']
                undo.append(('PATCH', path, {k: current.get(k, '') for k in changes}))
                core._ros7_rest_request('PATCH', path, payload=changes)
            else:
                created = core._ros7_rest_request('PUT', '/ip/firewall/nat', payload=desired)
                if not isinstance(created, dict) or not created.get('.id'):
                    raise error_type('Pembuatan NAT tidak mengembalikan ID; periksa NAT sebelum mengulang.')
                undo.append(('DELETE', '/ip/firewall/nat/' + created['.id'], None))
            changed += 1
        confirmed_secret = read('/ppp/secret', '.id,name,service,local-address,remote-address')
        if not any(r.get('.id') == secret['.id'] and r.get('name') == name and
                   all(str(r.get(k, '')) == v for k, v in desired_secret.items()) for r in confirmed_secret):
            raise error_type('Verifikasi secret setelah pembaruan gagal.')
        confirmed = read('/ip/firewall/nat', NAT_FIELDS)
        for _, desired in plans:
            if not any(all(normalized(k, rule.get(k, '')) == v for k, v in desired.items()) for rule in confirmed):
                raise error_type('Verifikasi NAT setelah pembaruan gagal.')
        conn.execute('UPDATE routers SET ip=?, l2tp_secret_id=?, webfig_port=?, winbox_port=? WHERE id=?',
                     (target, secret['.id'], int(plans[0][1]['dst-port']), int(plans[1][1]['dst-port']), router.id))
        return dict(label=router.label, old_ip=router.ip, ip=target, source=source,
                    nat_changed=changed, secret_changed=bool(secret_changes), warnings=[],
                    webfig_port=int(plans[0][1]['dst-port']), winbox_port=int(plans[1][1]['dst-port']),
                    l2tp_username=name, reconnect_local_changed='local-address' in secret_changes)

    try:
        with core._db() as conn:
            # Serialize allocation and configuration across concurrent admin requests.
            conn.execute('BEGIN IMMEDIATE')
            result = apply(conn)
    except Exception as exc:
        rollback_errors = []
        for method, path, payload in reversed(undo):
            try:
                core._ros7_rest_request(method, path, payload=payload)
            except Exception as rollback_exc:
                rollback_errors.append(str(rollback_exc))
        suffix = ''
        if undo:
            suffix = ' Periksa secret/NAT jika terjadi timeout; hasil request mungkin sudah diterapkan.'
        if rollback_errors:
            suffix += ' Pemulihan gagal: ' + '; '.join(rollback_errors)
        raise error_type(f'{str(exc).rstrip(". ")}{suffix}') from exc

    # Reconnect only after secret/NAT verification and database commit. Do not
    # roll back committed configuration if the client takes time to reconnect.
    result['reconnect_requested'] = False
    result['connection_pending'] = False
    try:
        latest = read('/ppp/active', '.id,name,service,address')
        matches = [r for r in latest if r.get('name') == result['l2tp_username'] and r.get('service') == 'l2tp']
        if len(matches) > 1:
            raise error_type('Sesi L2TP ganda; reconnect otomatis dibatalkan.')
        for row in matches:
            if row.get('address') != result['ip'] or result['reconnect_local_changed']:
                if not row.get('.id'):
                    raise error_type('ID sesi L2TP tidak tersedia.')
                core._ros7_rest_request('DELETE', '/ppp/active/' + row['.id'])
                result['reconnect_requested'] = True
                result['connection_pending'] = True
        if not matches:
            result['connection_pending'] = True
        if result['reconnect_requested']:
            for _ in range(3):
                time.sleep(1)
                latest = read('/ppp/active', '.id,name,service,address')
                if any(r.get('name') == result['l2tp_username'] and r.get('service') == 'l2tp'
                       and r.get('address') == result['ip'] for r in latest):
                    result['connection_pending'] = False
                    break
    except Exception as exc:
        result['connection_pending'] = True
        result['warnings'].append(f'Konfigurasi sudah tersimpan, tetapi pemeriksaan/reconnect L2TP gagal: {exc}')
    return result
