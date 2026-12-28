"""QRIS nominal tetap dari payload merchant, tanpa perubahan identitas penerima."""
import base64
import binascii
import io
from decimal import Decimal, InvalidOperation

DEFAULT_STATIC_PAYLOAD = (
    "00020101021126570011ID.DANA.WWW011893600915348860606502094886060650303UMI"
    "51440014ID.CO.QRIS.WWW0215ID10232832756010303UMI5204481453033605802ID"
    "5909Kipli Net6015Kabupaten Brebe610552276630422DB"
)


def parse_tlv(payload):
    fields = {}
    pos = 0
    while pos < len(payload):
        header = payload[pos:pos + 4]
        if len(header) != 4 or not header.isascii() or not header.isdigit():
            raise ValueError("Struktur payload QRIS tidak valid.")
        tag, size = header[:2], int(header[2:])
        end = pos + 4 + size
        if not size or end > len(payload) or tag in fields:
            raise ValueError("Panjang atau tag QRIS tidak valid.")
        fields[tag] = payload[pos + 4:end]
        pos = end
    return fields


def static_to_dynamic_qris(payload, amount):
    fields = parse_tlv(payload)
    if list(fields)[-1:] != ['63'] or len(fields['63']) != 4:
        raise ValueError("CRC QRIS tidak ditemukan.")
    if f'{binascii.crc_hqx(payload[:-4].encode(), 0xffff):04X}' != fields['63'].upper():
        raise ValueError("CRC payload QRIS tidak valid.")
    if fields.get('00') != '01' or fields.get('53') != '360' or fields.get('58') != 'ID':
        raise ValueError("Payload harus QRIS Indonesia dalam Rupiah.")
    try:
        value = Decimal(str(amount))
    except InvalidOperation as exc:
        raise ValueError("Nominal QRIS tidak valid.") from exc
    if not value.is_finite() or value <= 0 or value != value.to_integral_value() or value >= 10**13:
        raise ValueError("Nominal QRIS harus Rupiah bulat positif, maksimal 13 digit.")
    fields['01'] = '12'
    fields['54'] = str(int(value))
    del fields['63']
    body = ''.join(f'{tag}{len(fields[tag]):02d}{fields[tag]}' for tag in sorted(fields)) + '6304'
    return body + f'{binascii.crc_hqx(body.encode(), 0xffff):04X}'


def qris_image_data_uri(payload, amount):
    import qrcode
    from PIL import Image, ImageDraw, ImageFont

    dynamic = static_to_dynamic_qris(payload, amount)
    qr = qrcode.QRCode(error_correction=qrcode.constants.ERROR_CORRECT_H, border=4, box_size=1)
    qr.add_data(dynamic)
    qr.make(fit=True)
    # Integer scaling preserves module edges and the four-module quiet zone.
    qr.box_size = max(1, 640 // (qr.modules_count + 8))
    qr_img = qr.make_image(fill_color='black', back_color='white').convert('RGB')
    card = Image.new('RGB', (820, 1120), '#f7f9fb')
    draw = ImageDraw.Draw(card)
    draw.rounded_rectangle((34, 34, 786, 1086), radius=32, fill='white', outline='#d8dee7', width=2)
    draw.rounded_rectangle((70, 70, 750, 178), radius=22, fill='#0f766e')

    def font(size):
        for name in ('DejaVuSans.ttf', 'C:/Windows/Fonts/arial.ttf'):
            try:
                return ImageFont.truetype(name, size)
            except OSError:
                pass
        return ImageFont.load_default(size=size)

    def centered(y, text, size, color):
        draw.text((410, y), text, font=font(size), fill=color, anchor='mt')

    centered(100, 'QRIS DINAMIS', 40, 'white')
    centered(210, parse_tlv(payload).get('59', 'Kipli Net'), 38, '#111827')
    centered(265, 'Kabupaten Brebes', 22, '#6b7280')
    centered(310, f'Rp {int(amount):,}'.replace(',', '.'), 46, '#0f766e')
    centered(375, 'Scan untuk membayar tagihan internet', 24, '#4b5563')
    card.paste(qr_img, ((820 - qr_img.width) // 2, 420))
    centered(1050, 'Periksa penerima dan nominal sebelum membayar', 22, '#6b7280')
    buffer = io.BytesIO()
    card.save(buffer, format='PNG')
    return 'data:image/png;base64,' + base64.b64encode(buffer.getvalue()).decode('ascii')
