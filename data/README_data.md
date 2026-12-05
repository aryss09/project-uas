# README Data

## Tujuan Folder Data

Folder ini digunakan untuk menyimpan data mentah dan data hasil pemrosesan yang digunakan dalam proyek UAS ETL Dengue dan Cuaca.

## Sumber Data

### 1. OpenDengue

OpenDengue digunakan sebagai sumber data jumlah kasus dengue.

Data yang dibutuhkan:

- wilayah,
- periode pencatatan,
- jumlah kasus,
- metadata sumber,
- definisi kasus.

Catatan:

- Dengue dalam konteks Indonesia dikenal sebagai DBD.
- Definisi kasus harus diperiksa dari metadata sumber.
- Jangan langsung menyamakan semua catatan dengue sebagai DBD klinis tanpa melihat metadata.

### 2. Open-Meteo

Open-Meteo digunakan sebagai sumber data cuaca historis.

Data yang dibutuhkan:

- waktu pengamatan,
- suhu,
- kelembapan relatif,
- presipitasi,
- koordinat,
- zona waktu.

Catatan:

- Data cuaca diambil dari titik koordinat referensi.
- Data ini bukan rata-rata seluruh provinsi.
- Data per jam perlu diringkas menjadi data bulanan.

## Struktur Folder

```text
data/
├── raw/
│   ├── opendengue/
│   └── openmeteo/
├── processed/
│   ├── dengue_monthly.csv
│   ├── weather_monthly.csv
│   └── dengue_weather_joined.csv
└── README_data.md
```

## Contoh Satu Batch

Contoh yang dipakai untuk menjelaskan alur:

```yaml
province: Jawa Timur
month: 2023-01
dengue_source: OpenDengue
weather_source: Open-Meteo
weather_reference_point: Surabaya
```

## Pemeriksaan Data

Sebelum data dipakai, periksa:

- apakah provinsi tersedia,
- apakah bulan tersedia,
- apakah jumlah kasus kosong,
- apakah ada duplikasi,
- apakah periode pencatatan sesuai bulanan,
- apakah data cuaca memiliki jam yang cukup,
- apakah metadata definisi kasus tersedia.

## Catatan Penting

Hasil audit snapshot aktual (diakses `2026-12-04`):

1. **OpenDengue (`V1.3.1`, `Spatial_extract_V1_3_1.csv` & `sourcedata_V1.3.csv`)**:
   - Disaring untuk Indonesia (`ISO_A0 == 'IDN'`), menghasilkan **8.178 baris** historis dan **25 UUID metadata sumber**.
   - Data contoh awal **Jawa Timur (`ID-JI`) Januari 2023 (`2023-01`)** tersedia dengan `dengue_total = 1637` dan sumber `WHOSEARO-IDN-2024-Y01-03` (`case_definition_original = "Number of reported total dengue cases"`).
   - Untuk periode **2022–2023 (24 bulan)**, 34 provinsi memiliki kelengkapan 24/24 bulan (`Admin1`, `Month`, tanpa nilai `NULL` pada `dengue_total`).
   - Ditemukan keanehan penamaan di sumber mentah seperti pemotongan string (`KALIMANTAN SELATA`, `SULAWESI SELATA`, `SUMATERA SELATA`, `D.I YOGYA`) dan kode `RNE_iso_code` yang sama untuk provinsi pemekaran (`ID-KI`, `ID-PA`, `ID-PB`), sehingga normalisasi nama/kode provinsi wajib dilakukan di `src/parse_dengue.py`.
2. **Open-Meteo (`Historical Weather API`, model `ERA5 reanalysis`)**:
   - Diambil untuk 5 provinsi referensi (2022–2023, 24 bulan per provinsi = 120 file JSON bulanan):
     - `ID-JI` (Jawa Timur — Surabaya: `-7.2575, 112.7521`, `Asia/Jakarta`)
     - `ID-JK` (DKI Jakarta — Jakarta: `-6.2088, 106.8456`, `Asia/Jakarta`)
     - `ID-JB` (Jawa Barat — Bandung: `-6.9175, 107.6191`, `Asia/Jakarta`)
     - `ID-JT` (Jawa Tengah — Semarang: `-6.9667, 110.4167`, `Asia/Jakarta`)
     - `ID-BA` (Bali — Denpasar: `-8.6705, 115.2126`, `Asia/Makassar`)
   - Setiap file bulanan memuat array `hourly` lengkap (672, 720, atau 744 jam sesuai jumlah hari pada bulan terkait).


## Catatan Data Saat Menggunakan Docker

RabbitMQ dan MySQL berjalan di dalam container, sedangkan script Python dijalankan dari laptop pada tahap awal. Karena itu, path file data yang dibaca oleh script Python mengikuti path di laptop, bukan path di dalam container.

Contoh path lokal:

```text
data/raw/opendengue/opendengue_indonesia.csv
data/raw/openmeteo/ID-JI_2023-01.json
```

Jika nanti worker juga dimasukkan ke Docker, folder data perlu di-mount ke container melalui `volumes` pada `docker-compose.yml`.
