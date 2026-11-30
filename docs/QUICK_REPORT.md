# Quick Report — Lab 12: Otomasi Pipeline Data

**Mata kuliah:** Rekayasa Data · **Tanggal:** 30 November 2026

## 1. Apa yang dikerjakan di lab ini?

Di Practice 10, semua proses data (membaca file, membersihkan data, menyusun tabel,
mengecek kualitas, sampai membuat laporan) ada di **satu script Python**, dan script itu
harus dijalankan sendiri setiap kali dibutuhkan.

Di lab ini, proses yang sama dipecah menjadi beberapa tahap kecil, masing-masing dengan alatnya sendiri,
seperti yang biasa dilakukan tim data di industri:

1. **Mengambil dan memuat data**: file CSV penjualan, pelanggan, dan produk disalin apa adanya ke database (DuckDB).
2. **Membersihkan dan menyusun data**: dikerjakan oleh **dbt** dengan SQL, sampai terbentuk tabel siap analisis.
3. **Mengecek kualitas data**: dbt menjalankan pemeriksaan otomatis, misalnya "apakah ada ID ganda?" atau "apakah ada pelanggan yang tidak terdaftar?".
4. **Menjalankan semuanya otomatis**: **Airflow** menjalankan tahap-tahap di atas setiap hari, sesuai urutan, lengkap dengan catatan (log) dan percobaan ulang kalau gagal.

**Catatan lingkungan kerja:** saya mengerjakan lab ini di laptop Windows. dbt dan DuckDB bisa
berjalan normal, tetapi Airflow tidak bisa dijalankan langsung di Windows. Karena itu, bagian Airflow
saya uji dengan menjalankan setiap tahapnya **secara berurutan persis seperti yang dilakukan Airflow**.
Hasilnya sama, hanya tanpa tampilan web Airflow.

## 2. Part B — Menjalankan pipeline secara manual

Langkah-langkah pipeline saya jalankan satu per satu:

- Data berhasil dimuat: **20 pelanggan, 10 produk, dan 244 transaksi penjualan**.
- Proses pembersihan dan penyusunan tabel berhasil membuat 8 tabel.
- Dari **18 pemeriksaan kualitas, 17 lolos dan 1 memberi peringatan**. Tidak ada yang gagal.

**Pertanyaan 1 — Bagian SQL mana yang menggantikan langkah pandas di Practice 10?**

| Langkah di Practice 10 (pandas) | Penggantinya di dbt (SQL) |
|---|---|
| Mengubah teks menjadi tanggal (`to_datetime`) | `try_cast(... as date)`: kalau tanggalnya tidak valid, diisi kosong |
| Mengisi jumlah barang yang kosong dengan 0 (`fillna(0)`) | `coalesce(..., 0)` |
| Menghapus transaksi ganda (`drop_duplicates`) | `row_number()`: hanya satu baris per nomor order yang disimpan |
| Membuang jumlah barang yang negatif | `where quantity >= 0` |

**Pertanyaan 2 — Data awal ada 244 baris, tapi tabel akhir hanya 241. Ke mana 3 baris sisanya?**

Saya telusuri dengan query, dan ternyata ketiganya memang sengaja dibuang karena datanya bermasalah:

| Order | Masalahnya | Akibatnya |
|---|---|---|
| 1011 | Tercatat **dua kali** (duplikat) | Satu salinan dihapus |
| 1241 | Jumlah barang **-1** (tidak masuk akal) | Dibuang |
| 1242 | Tanggalnya tertulis **"not-a-date"** | Tidak dimasukkan ke tabel akhir |

Menariknya, order 1243 yang jumlah barangnya kosong **tidak dibuang**. Jumlahnya diisi 0.

**Pertanyaan 3 — Kenapa ada 1 peringatan, dan kenapa hanya peringatan, bukan error?**

Peringatan itu muncul karena ada satu transaksi tanpa tanggal yang valid (order 1242).
Pemeriksaan ini memang diatur hanya sebagai **peringatan**, karena baris tersebut sudah
disaring dan tidak ikut masuk ke tabel akhir. Jadi pipeline tidak perlu dihentikan, cukup
diberi tahu supaya bisa ditindaklanjuti.

**Pertanyaan 4 — Bagaimana dbt tahu tabel mana yang harus dibuat lebih dulu?**

Setiap file SQL di dbt menyebut tabel sumbernya dengan `ref('nama_tabel')`. Dari situ dbt
membuat "peta ketergantungan" sendiri, lalu otomatis membangun tabel sumber lebih dulu
sebelum tabel yang memakainya. Kita tidak perlu mengatur urutannya secara manual.

## 3. Part C — Cara kerja Airflow

Dari file `dags/retail_pipeline.py`:

- **Jadwal:** pipeline dijalankan **setiap hari** (`@daily`), dan tidak mengejar jadwal yang terlewat.
- **Percobaan ulang:** kalau sebuah tahap gagal, Airflow **mencoba lagi satu kali** setelah 20 detik.
  Khusus tahap pengecekan kualitas data, percobaan ulang dimatikan, karena data yang salah
  tidak akan menjadi benar hanya dengan diulang.
- **Urutan tahap:** ditulis dengan tanda `>>`:
  cek file → muat data → bersihkan & susun → cek kualitas → laporan → ekspor CSV.
- Tahap "muat data" mengirimkan jumlah baris yang dimuat (20 pelanggan, 10 produk, 244 penjualan)
  supaya bisa dilihat dari tampilan Airflow.

## 4. Part D — Otomasi dalam aksi

**Skenario 1: ada data penjualan baru (Juli 2024)**

File penjualan Juli saya tambahkan, lalu pipeline dijalankan lagi **tanpa mengubah kode sedikit pun**.
Data penjualan bertambah menjadi 289 baris, dan bulan Juli langsung muncul di laporan:

| Bulan | Pendapatan |
|---|---|
| Januari 2024 | Rp78.750.000 |
| Februari 2024 | Rp181.150.000 |
| Maret 2024 | Rp131.650.000 |
| April 2024 | Rp83.950.000 |
| Mei 2024 | Rp109.550.000 |
| Juni 2024 | Rp130.550.000 |
| **Juli 2024** | **Rp81.300.000** |

**Skenario 2: masuk data yang rusak**

Saya memasukkan file yang berisi transaksi dari pelanggan nomor 999, padahal pelanggan itu tidak terdaftar.

- Tahap yang **gagal**: **pengecekan kualitas** (`dbt_test`). Pemeriksaan "semua pelanggan di
  data penjualan harus terdaftar" mendeteksi 1 baris yang bermasalah.
- Tahap yang **tidak dijalankan**: **laporan** dan **ekspor CSV**. Ini justru bagus, karena
  laporan tidak dibuat dari data yang salah.
- Setelah file rusak itu dihapus, pipeline kembali berjalan normal tanpa error.

**Diskusi: apakah data rusak itu sudah terlanjur masuk ke database?**

**Ya, sudah.** Saya cek langsung, dan transaksi pelanggan 999 (order 1289) memang sudah ada
di tabel penjualan. Penyebabnya, tabel dibuat lebih dulu, baru setelah itu dicek.

Solusinya adalah memakai **`dbt build`**, yang membuat dan mengecek setiap tabel secara bergantian.
Kalau satu tabel gagal dicek, tabel-tabel yang bergantung padanya tidak ikut dibuat, sehingga
data yang salah tidak menyebar ke laporan. Cara lain: data dicek sejak masih berupa data mentah,
atau dibuat dulu di "ruang uji" dan baru dipindahkan ke database utama kalau sudah lolos pemeriksaan.

## 5. Part E — Latihan

Analisis dari tugas Practice 10 saya jadikan bagian dari pipeline otomatis:

| No | Yang dibuat | Isinya |
|---|---|---|
| 1 | Penjualan per wilayah per bulan | Jumlah order, barang terjual, dan pendapatan tiap wilayah setiap bulan |
| 2 | Top 5 produk per kategori | Peringkat produk terlaris di setiap kategori |
| 3 | Pertumbuhan pendapatan bulanan | Perbandingan pendapatan tiap bulan dengan bulan sebelumnya (dalam persen) |
| 4 | Pelanggan dengan belanja terbanyak | Peringkat pelanggan berdasarkan total belanja |
| 5 | Pemeriksaan kualitas baru | Kategori produk hanya boleh Electronics, Accessories, atau Furniture; tiap pelanggan hanya muncul sekali di daftar peringkat |
| 6 | Tahap baru di Airflow | Setelah laporan dibuat, hasilnya otomatis disimpan sebagai file `data/export/monthly_revenue.csv` |

**Hasil akhir:** 12 tabel berhasil dibuat, dan dari **21 pemeriksaan kualitas, 20 lolos dan 1 peringatan**
(peringatan yang sama seperti sebelumnya). Tidak ada yang gagal.

**Beberapa temuan menarik** (data Januari–Juli 2024):
- **Pertumbuhan pendapatan** naik-turun cukup tajam: Februari naik **130%**, lalu Maret dan April turun
  (−27% dan −36%), naik lagi di Mei (+30%) dan Juni (+19%), kemudian turun di Juli (−38%).
- **Produk terlaris per kategori:** Phone untuk Electronics (Rp364 juta), Chair untuk Furniture
  (Rp93,8 juta), dan Keyboard untuk Accessories (Rp21,6 juta).
- **Pelanggan dengan belanja terbanyak:** Nanda Pratama dari Papua (Rp65,9 juta), Budi Santoso
  dari Kalimantan (Rp64,2 juta), dan Sinta Dewi dari Sulawesi (Rp57,55 juta).

## 6. Lesson Learned

1. **Memecah pekerjaan jadi tahap-tahap kecil itu sangat membantu.** Dulu, kalau ada yang error,
   saya harus membaca seluruh script. Sekarang langsung terlihat tahap mana yang bermasalah.

2. **Pengecekan kualitas data sebaiknya otomatis.** Dengan dbt, aturan seperti "tidak boleh ada ID
   ganda" cukup ditulis sekali dan selalu dicek setiap pipeline berjalan, jadi tidak mungkin lupa.

3. **Tidak semua masalah data harus menghentikan pipeline.** Tanggal yang rusak cukup jadi
   peringatan karena barisnya sudah disaring. Tapi pelanggan yang tidak terdaftar harus jadi error,
   karena bisa membuat laporan salah. Menentukan mana yang "peringatan" dan mana yang "error"
   adalah keputusan yang perlu dipikirkan dengan matang.

4. **Otomasi menghemat waktu dan mengurangi kesalahan manusia.** Begitu ada data baru, pipeline langsung
   memprosesnya tanpa perlu mengubah kode. Kalau ada data rusak, pipeline berhenti sendiri sebelum
   laporan dibuat.

5. **Mengecek data setelah masuk database itu belum cukup.** Dari skenario data rusak, saya belajar bahwa
   data yang salah bisa sudah terlanjur tersimpan. Lebih baik data dicek **sebelum** masuk ke
   database utama.

6. **Menjalankan ulang pipeline harus selalu memberi hasil yang sama.** Karena tabel selalu dibuat
   ulang dari awal dan semua file penjualan dibaca berdasarkan pola nama, pipeline aman dijalankan
   berkali-kali tanpa membuat data dobel.

7. **Lingkungan kerja yang seragam itu penting.** Saya sendiri mengalami Airflow tidak bisa berjalan
   di laptop Windows. Dari situ saya paham kenapa tim data memakai lingkungan yang sama untuk semua
   orang (misalnya Docker atau Codespaces), supaya tidak ada lagi masalah "di laptop saya bisa, di
   laptop kamu tidak".
