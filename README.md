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
tetap memakai IP tersimpan sampai admin menjalankan **Sinkron Data**.
Sinkron Data mengalokasikan IP dari subnet tersebut serta memperbarui secret L2TP dan NAT. Restart aplikasi setelah mengubah `.env`.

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
4. Admin menekan **Sinkron Data** pada router di halaman Administrator untuk menyelaraskan IP, secret L2TP, NAT, lalu menyinkronkan pelanggan dari active/secret ke payment_state dan menghitung tagihan router. Login, membuka daftar pembayaran, dan pengingat tidak menyinkronkan daftar pelanggan otomatis. Kredensial API router harus sudah tersimpan melalui login pemilik atau edit router di admin. Kegagalan mengambil data mempertahankan hasil sinkron sebelumnya.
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

- `WA_SEND_MESSAGE_URL`: endpoint teks (default `https://wa.sukipli.work/send-message`).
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

## Satu tombol Sinkron Data

Pada halaman Administrator, **Sinkron Data** menjalankan satu alur:

1. Membaca subnet `ROS7_L2TP_REMOTE_NETWORK` dan alamat server `ROS7_L2TP_LOCAL_ADDRESS` dari konfigurasi `.env` yang dimuat saat aplikasi mulai.
2. Mencocokkan username L2TP tersimpan dengan secret server pusat. Membaca database, active, secret, dan NAT untuk menghindari penggunaan IP akun lain.
3. Mempertahankan IP router jika sudah valid dalam subnet dan tidak bentrok. Jika tidak, mengambil IP host kosong pertama; alamat network, broadcast, dan server tidak dialokasikan.
4. Memperbarui `local-address` serta `remote-address` secret L2TP dan rule NAT aplikasi `auto-webfig`/`auto-winbox`. Port publik memakai port tersimpan, atau prefix + oktet terakhir IP. Jika bentrok, dipilih port kosong berikutnya setelah port kandidat/terakhir layanan tersebut di database. Port WebFig/Winbox disimpan agar tautan remote dan penghapusan NAT tetap sesuai.
5. Membaca ulang secret/NAT untuk verifikasi, kemudian menyimpan IP ke database. Alokasi memakai transaksi database untuk menyerialkan permintaan sinkron bersamaan.
6. Bila sesi L2TP masih menggunakan alamat lama atau alamat lokal berubah, memutus hanya sesi akun terkait agar client menyambung kembali dengan konfigurasi baru. Sistem memeriksa koneksi ulang selama maksimal tiga jeda satu detik, di luar waktu request REST.
7. Setelah L2TP tersedia pada IP tujuan, menyinkronkan pelanggan dan tagihan melalui API router.

Rule NAT manual tidak diambil alih. Benturan port, pemetaan akun ambigu, subnet penuh,
atau kegagalan baca menghentikan pembaruan. Jika perubahan secret/NAT gagal, sistem
mencoba memulihkan konfigurasi lama dan tidak menyimpan IP baru di database.
Kegagalan pemulihan atau timeout dilaporkan untuk pemeriksaan langsung di MikroTik.

Pemeriksaan benturan port melewati rule nonaktif/invalid dan action `passthrough`/`log`.
Jika kedua rule memiliki batasan alamat tujuan yang tidak beririsan, port yang sama
tidak dianggap bertabrakan. Rule aktif tanpa batasan port yang dapat menghentikan atau
mengalihkan trafik tetap diperiksa; rule dinamis tidak otomatis diabaikan.
Pesan benturan menampilkan ID, action, port, tujuan, komentar, dan kondisi Hotspot/interface
yang tersedia agar rule penghalang bisa dikenali tanpa menghapus rule secara coba-coba.

Kegagalan reconnect atau sinkron tagihan setelah konfigurasi jaringan tersimpan dilaporkan
sebagai hasil sebagian: IP baru tetap tersimpan, tagihan lama dipertahankan. Klik tombol
yang sama setelah koneksi pulih untuk menyelesaikan sinkronisasi. Klik ulang tidak
mengalokasikan IP baru bila IP sekarang sudah sesuai dan tidak bentrok.

Referensi: [RouterOS PPP AAA ? alamat secret dan disconnect sesi](https://manual.mikrotik.com/docs/authentication-authorization-accounting/ppp-aaa/),
[RouterOS REST API](https://manual.mikrotik.com/docs/developer-guides/rest-api/).

NAT remote aplikasi memakai `hotspot=!from-client`, sehingga tidak beririsan dengan
rule jump Hotspot `hotspot=from-client`. Klien Hotspot tidak menggunakan NAT remote ini.
Rule Hotspot tetap dipertahankan. Fallback port memeriksa NAT aktif serta reservasi port
router lain di database; aturan catch-all yang benar-benar beririsan tetap menghentikan sinkron.
Kolom `webfig_port` dan `winbox_port` ditambahkan otomatis saat aplikasi mulai.
