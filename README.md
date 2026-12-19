# Laporan Otomatis Kelas 5C

Membangkitkan laporan PDF dari data platform dengan **satu perintah**:

```
python jalankan_laporan.py --api http://127.0.0.1:8080 --dari 2026-12-19 --sampai 2026-12-19 --sintetis semua --keluaran hasil_19des
```

Di Windows (PowerShell) sama saja; ganti `--api` dengan alamat backend Azure-mu.

## Syarat
- Python 3.9 ke atas (hanya pustaka standar, tidak perlu `pip install`).
- **gnuplot** dengan terminal `pdfcairo` (Windows: `winget install gnuplot`, atau pemasang resmi).
- **pdflatex** (MiKTeX atau TeX Live) dengan paket `babel-indonesian`, `booktabs`, `float`, `array`, `hyperref`.
  MiKTeX memasang paket yang kurang secara otomatis.
- Komputer yang menjalankan skrip dapat membuka alamat backend (endpoint pembacaan bersifat publik).

## Parameter
| Parameter | Arti |
|---|---|
| `--api` | alamat backend |
| `--dari`, `--sampai` | tanggal awal dan akhir (UTC), keduanya inklusif |
| `--sintetis` | `tanpa` (baku: buang data sintetis), `hanya`, atau `semua` |
| `--perangkat` | daftar `device_id` dipisah koma (baku: semua) |
| `--keluaran` | folder keluaran |
| `--waktu-bangkit` | penanda waktu pembangkitan (ISO-8601 UTC, baku: sekarang); isi tetap bila ingin hasil yang dapat dibandingkan |

## Tujuh tahap
1. **Kueri** ke API (`kueri/*.json`, `kueri/kueri.md`).
2. **Agregasi** menjadi berkas `dat/*.dat` (satu per gambar).
3. **Statistik** menjadi `hasil/stat.json` (+ `.sha256`).
4. **gnuplot** menjadi `gbr/*.pdf` (skrip di `gp/`, tanpa angka hasil di dalamnya).
5. **nilai.tex** dibangkitkan dari `stat.json` (semua angka dan isi tabel).
6. **pdflatex** `-no-shell-escape` dua kali menjadi `laporan.pdf`.
7. **Hash** SHA-256 PDF (`laporan.pdf.sha256`). Seluruh berkas perantara dan log (`log/`) disimpan.

Templat `laporan.tex` tidak memuat angka hasil dan dapat dikompilasi sendiri (angka nol sebagai pengganti).

## Isi statistik (`hasil/stat.json`)
| Kelompok | Isi |
|---|---|
| Kesehatan penerimaan | tiba/diterima/ditolak/duplikat/di luar rentang per perangkat dan per jam, alasan penolakan, laju penolakan + selang Wilson 95% |
| Ketersediaan | proporsi waktu daring, jumlah dan lama episode luring (dari `state/online`) |
| Sebaran inferensi | frekuensi label per perangkat; akurasi, matriks konfusi, presisi/recall/F1 bila pesan membawa `label_benar` |
| Kelatenan | ujung ke ujung (waktu terima - `ts`, hanya `ts_sync` benar): median, P95, maks; waktu inferensi perangkat |
| Kampanye OTA | hasil per kampanye, lama rata-rata tiap keadaan |
| Pembandingan antarperangkat | chi-kuadrat homogenitas (frekuensi label), Mann-Whitney U (skor maksimum, latensi inferensi); ukuran efek V Cramer dan delta Cliff dengan selang bootstrap 95% (benih tetap); koreksi Holm-Bonferroni; asumsi dan keterbatasan ditulis di laporan |

Fungsi statistik dicocokkan dengan `scipy` (chi-kuadrat, Mann-Whitney U, delta Cliff) dan nilai acuan (Wilson, Holm): hasilnya sama.

## Dapat diulang
Dengan data, periode, parameter, dan `--waktu-bangkit` yang sama, `hasil/stat.json` dan `nilai.tex` **identik byte demi byte**
(sudah dicoba dua kali). **Hash PDF dapat berbeda**, karena gnuplot (cairo) menyisipkan waktu pembuatan pada tiap gambar. Pembanding
yang stabil adalah SHA-256 `stat.json` dan `nilai.tex`, dan nilai itu tercetak di halaman metadata PDF.

## Keamanan templat
Semua teks dari basis data (label, versi firmware, nama perangkat, alasan) di-escape (`\ { } $ & # ^ _ % ~ < > |` dan karakter kontrol)
sebelum masuk ke `nilai.tex`, dan `pdflatex` dijalankan dengan `-no-shell-escape`. Uji: `uji/isi_data_uji.py` mengirim label dan
versi firmware berisi `\input{/etc/passwd}` dan `\write18{id}`; `uji/cek_penyuntikan.py` memeriksa bahwa yang masuk hanya bentuk ter-escape
dan PDF tetap terbentuk dengan teks tampil apa adanya.

## Folder
- `jalankan_laporan.py` pembangkit; `laporan.tex` templat; `gp/` skrip gnuplot.
- `uji/` pengisi data uji sintetis dan pemeriksa penyuntikan.
- `contoh_hasil_SINTETIS/` contoh keluaran lengkap dari **data uji sintetis** (bukan hasil nyata).

## Batas yang perlu diketahui
- Zona waktu UTC. Penghitung penerimaan dicatat per jam per perangkat dan tidak memisahkan data sintetis.
- Ketersediaan hanya dapat dihitung untuk perangkat yang mengirim pesan `state/online`.
- Kelatenan ujung ke ujung memuat antrean di server bila pesan datang bergelombang (pada uji beban sintetis nilainya sampai sekitar 1,7 detik), dan bergantung pada jam perangkat.
- Diuji di Linux (Python 3.12, gnuplot 6.0, pdfTeX TeX Live 2023). **Belum diuji di Windows** maupun terhadap basis data Cosmos DB milikmu.
