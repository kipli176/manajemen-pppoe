# BayarInternet - Manajemen PPPoE & Billing Router MikroTik

Aplikasi Flask untuk membantu pemilik router mengelola:
- Active connection PPP
- PPP secret (tambah, edit, disable, hapus)
- Rekap pembayaran pelanggan
- Audit log pembayaran
- Billing bulanan per router

Sistem menggunakan:
- API RouterOS (`8728`) untuk manajemen router pemilik
- SQLite lokal (`pppoe_manager.db`)
- Integrasi REST API ROS7 (server pusat) untuk otomasi L2TP dan remote NAT (WebFig/Winbox)

## Struktur Proyek

- `main.py`: route web, auth, halaman admin/public/billing
- `core.py`: logika utama (DB, RouterOS API, billing, notifikasi)
- `templates/`: semua template Jinja2
- `static/`: CSS/JS/assets
- `docker-compose.yml`: runtime container
- `requirements.txt`: dependency Python

## Prasyarat

- Python `3.11+`
- MikroTik yang bisa diakses API (`8728`)
- (Opsional) Docker + Docker Compose

## Instalasi Lokal (Python)

1. Clone repo:
```bash
git clone https://github.com/kipli176/manajemen-pppoe.git
cd manajemen-pppoe
```

2. Buat virtualenv dan install dependency:
```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

3. Siapkan konfigurasi `.env`:
```bash
copy .env.example .env
```

4. Edit `.env` lalu isi credential sesuai server Anda.

5. Jalankan aplikasi:
```bash
python main.py
```

6. Buka:
- `http://localhost:5000`

## Instalasi Docker Compose

`docker-compose.yml` memakai network eksternal `cloudflared`.

Jika belum ada, buat sekali:
```bash
docker network create cloudflared
```

Lalu jalankan:
```bash
docker compose up -d
```

Aplikasi akan tersedia di:
- `http://localhost:5000`

## Login Default

- Administrator (Basic Auth):
  - Username: `admin`
  - Password: `password`

Endpoint admin:
- `http://localhost:5000/administrator`

## Environment Variable Penting

### Security
- `FLASK_SECRET_KEY` (default: `pppoe-local-secret`)
- `ADMIN_USERNAME` (default: `admin`)
- `ADMIN_PASSWORD` (default: `password`)
- `SESSION_COOKIE_SECURE` (`0`/`1`, default: `0`)
- `BILLING_LOGIN_MAX_AGE_SECONDS` (default: `604800`, 7 hari)

### ROS7 REST (server pusat)
- `ROS7_REST_BASE_URL` (default: `https://server.kipli.net/rest`)
- `ROS7_REST_USERNAME` (default: `kipli`)
- `ROS7_REST_PASSWORD` (default: `rahasia`)
- `ROS7_REST_TIMEOUT_SECONDS` (default: `20`)
- `ROS7_REST_VERIFY_SSL` (`0`/`1`, default: `1`)

### L2TP Default
- `ROS7_L2TP_SECRET_PROFILE` (default: `default`)
- `ROS7_L2TP_DEFAULT_PASSWORD` (default: `1234`)
- `ROS7_L2TP_CONNECT_TO` (default: `server.kipli.net`)
- `ROS7_L2TP_LOCAL_ADDRESS` (default: `100.64.16.1`)
- `ROS7_L2TP_REMOTE_NETWORK` (default: `100.64.16.0/24`)
- `ROS7_L2TP_USERNAME_PREFIX` (default: `billing`)

Subnet L2TP menggunakan `100.64.16.0/24`: alamat lokal server `100.64.16.1`,
dan alokasi IP remote router `100.64.16.2` sampai `100.64.16.254` (melewati IP yang sudah dipakai).
Perubahan konfigurasi ini berlaku untuk alokasi baru. Router yang sudah terdaftar
tetap memakai IP tersimpan; migrasinya perlu menyelaraskan database, secret L2TP,
dan aturan NAT pada server pusat. Restart aplikasi setelah mengubah `.env`.

### Proxy Port Remote
- `WEBFIG_PROXY_HOST` (default: `server.kipli.net`)
- `WEBFIG_PROXY_PREFIX` (default: `6000`)
- `ROS7_WEBFIG_TO_PORT` (default: `80`)
- `WINBOX_PROXY_HOST` (default: ikut `WEBFIG_PROXY_HOST`)
- `WINBOX_PROXY_PREFIX` (default: `7000`)
- `ROS7_WINBOX_TO_PORT` (default: `8291`)

## Alur Singkat Penggunaan

1. Pemilik router daftar dari halaman register billing.
2. Sistem membuat akun L2TP ke server pusat + simpan data router.
3. Pemilik login billing per router.
4. Admin menekan **Sinkron Data** pada router di halaman Administrator untuk menyinkronkan pelanggan dari active/secret ke payment_state dan menghitung tagihan router. Login, membuka daftar pembayaran, dan pengingat tidak menyinkronkan daftar pelanggan otomatis. Kredensial API router harus sudah tersimpan melalui login pemilik atau edit router di admin. Kegagalan mengambil data mempertahankan hasil sinkron sebelumnya.
5. Jika billing router belum lunas, menu tertentu dikunci sampai admin menandai bayar.

## Catatan Operasional

- Database lokal: `pppoe_manager.db` (backup file ini secara berkala).
- `web.py` sudah di-ignore dan tidak dipakai untuk runtime utama.
- Mode debug saat ini aktif di `main.py` (`debug=True`) untuk development.

## Rekomendasi Produksi

- Ganti `ADMIN_PASSWORD` dan `FLASK_SECRET_KEY`.
- Jalankan di reverse proxy HTTPS.
- Set `SESSION_COOKIE_SECURE=1`.
- Batasi akses endpoint administrator.

## Notifikasi WhatsApp dan QRIS

- `WA_SEND_MESSAGE_URL`: endpoint teks (default `https://wa.sukipli.work/send-message`). Jika belum diatur, konfigurasi lama `WA_GATEWAY_URL` tetap digunakan.
- `WA_SEND_IMAGE_URL`: endpoint gambar (default `https://wa.sukipli.work/send-image`).
- `WA_QRIS_STATIC_PAYLOAD`: payload merchant QRIS; default payload Kipli Net yang diberikan pemilik proyek.
- `WA_TIMEOUT`: timeout pengiriman dalam detik (default `20`).

Pasang dependensi dengan `pip install -r requirements.txt`, lalu restart aplikasi.
Notifikasi manual admin dan pengingat H-3 mengirim gambar QRIS ke WhatsApp pemilik router
bila nominal tagihan siklus berjalan lebih dari nol. Notifikasi lunas menggunakan teks.
Tombol **Kirim QRIS ke WhatsApp** pada billing mengirim gambar langsung ke nomor pemilik router;
admin menerima salinan informasi berupa teks. Pengiriman ke admin saja tidak dihitung sebagai
keberhasilan permintaan QRIS pemilik router.

Nominal berasal dari tagihan tersimpan hasil sinkron manual admin. Generator memvalidasi
struktur dan CRC payload, mengisi metode inisiasi `12` serta nominal `54`, dan menghitung ulang CRC.
Identitas merchant dan kota dalam payload tetap dipertahankan; teks kartu menampilkan Kabupaten Brebes.
QRIS ini tidak menyediakan webhook pembayaran, nomor transaksi unik, maupun kedaluwarsa otomatis.
Status lunas tetap dikonfirmasi admin. Uji pemindaian dengan aplikasi pembayaran sebelum pemakaian operasional.

Referensi struktur EMV: [spesifikasi merchant-presented QR, HKMA](https://www.hkma.gov.hk/media/eng/doc/key-functions/financial-infrastructure/infrastructure/retail-payment-initiatives/Common_QR_Code_Specification.pdf).
