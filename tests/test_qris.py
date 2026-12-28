import base64
import binascii
import io
import json
import unittest
from unittest.mock import patch, MagicMock

from PIL import Image
from core import MikroTikCore
from qris import DEFAULT_STATIC_PAYLOAD, parse_tlv, static_to_dynamic_qris, qris_image_data_uri


class QrisTests(unittest.TestCase):
    def test_amount_crc_and_preserved_merchant(self):
        original = parse_tlv(DEFAULT_STATIC_PAYLOAD)
        for amount in (500, 150000, 9999999999999):
            payload = static_to_dynamic_qris(DEFAULT_STATIC_PAYLOAD, amount)
            fields = parse_tlv(payload)
            self.assertEqual(fields['54'], str(amount))
            self.assertEqual(fields['01'], '12')
            self.assertEqual(fields['63'], f'{binascii.crc_hqx(payload[:-4].encode(), 0xffff):04X}')
            for tag in ('26', '51', '52', '53', '58', '59', '60', '61'):
                self.assertEqual(fields[tag], original[tag])
            # Replacing an existing amount must not duplicate its tag.
            self.assertEqual(parse_tlv(static_to_dynamic_qris(payload, 700))['54'], '700')

    def test_invalid_input_rejected(self):
        for amount in (0, -1, 1.5, 'NaN', 'Infinity', True, 10**13):
            with self.subTest(amount=amount), self.assertRaises(ValueError):
                static_to_dynamic_qris(DEFAULT_STATIC_PAYLOAD, amount)
        for payload in ('', DEFAULT_STATIC_PAYLOAD[:-1], DEFAULT_STATIC_PAYLOAD[:-4] + '0000'):
            with self.assertRaises(ValueError):
                static_to_dynamic_qris(payload, 500)

    def test_image_and_gateway_contract(self):
        uri = qris_image_data_uri(DEFAULT_STATIC_PAYLOAD, 150000)
        image = Image.open(io.BytesIO(base64.b64decode(uri.split(',', 1)[1])))
        self.assertEqual(image.size, (820, 1120))
        self.assertEqual(image.format, 'PNG')
        core = MikroTikCore.__new__(MikroTikCore)
        response = MagicMock()
        response.__enter__.return_value = response
        response.status = 200
        response.read.return_value = b'{"success":true}'
        with patch('core.urlrequest.urlopen', return_value=response) as post:
            self.assertTrue(core._send_wa_billing('081234567890', 'Tagihan', 150000)['ok'])
            request = post.call_args.args[0]
            data = json.loads(request.data)
            self.assertEqual(data['number'], '6281234567890')
            self.assertEqual(data['caption'], 'Tagihan')
            self.assertTrue(data['image'].startswith('data:image/png;base64,'))
            self.assertTrue(request.full_url.endswith('/send-image'))
            response.read.return_value = b'{"success":false,"error":"rejected"}'
            self.assertFalse(core._send_wa_billing('081234567890', 'Tagihan', 500)['ok'])
        with patch.object(core, '_send_wa_message', return_value={'ok': True}) as message:
            core._send_wa_billing('081234567890', 'Lunas', 0)
            message.assert_called_once()

    def test_qris_request_targets_owner_and_reports_failure(self):
        core = MikroTikCore.__new__(MikroTikCore)
        summary = dict(label='Test', wa_number='081234567890', amount_due_current_cycle=150000)
        with patch.object(core, 'get_router_billing_summary', return_value=summary), \
             patch.object(core, '_send_wa_message', return_value={'ok': True}), \
             patch.object(core, '_send_wa_billing', return_value={'ok': False, 'error': 'offline'}) as send:
            result = core.send_router_billing_notification(1, 'request_qris')
            self.assertEqual(send.call_args.args[2], 150000)
            self.assertEqual(result['sent_router'], 0)
            self.assertEqual(result['failed'][0]['scope'], 'router')

    def test_request_api_does_not_count_admin_only_delivery_as_success(self):
        core = MikroTikCore.__new__(MikroTikCore)
        with patch('core.MikroTikCore', return_value=core):
            import main
        with patch.object(main, 'core', core), patch.object(main, '_is_billing_authenticated', return_value=True):
            client = main.app.test_client()
            with patch.object(core, 'send_router_billing_notification', return_value={'sent_admin': 1, 'sent_router': 0}):
                self.assertEqual(client.post('/billing/api/1/request-qris').status_code, 502)
            with patch.object(core, 'send_router_billing_notification', return_value={'sent_admin': 0, 'sent_router': 1}):
                self.assertEqual(client.post('/billing/api/1/request-qris').status_code, 200)


if __name__ == '__main__':
    unittest.main()
