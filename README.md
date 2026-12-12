# UAS ETL Dengue dan Cuaca

## Ringkasan Proyek

Proyek ini membuat sistem aggregator data untuk menggabungkan data kasus dengue atau DBD dan data cuaca historis. Data kasus berasal dari OpenDengue, sedangkan data cuaca berasal dari Open-Meteo. Sistem mengambil data, merapikan struktur data, menyamakan wilayah dan bulan, lalu menyimpan hasil gabungan ke database.

Istilah dengue digunakan karena sumber data internasional memakai istilah tersebut. Dalam konteks umum di Indonesia, dengue lebih dikenal sebagai demam berdarah dengue atau DBD. Dengue adalah penyakit akibat infeksi virus dengue yang ditularkan melalui nyamuk, terutama *Aedes aegypti*. Dengue bukan nama nyamuk.

## Masalah & Tujuan

Data kasus dengue dan data cuaca berasal dari sumber berbeda (struktur tabular wilayah-periode vs deret waktu per jam berbasis koordinat), sehingga tidak bisa langsung digabung tanpa proses ETL.

Tujuan proyek ini adalah menghasilkan satu tabel gabungan `fact_dengue_weather` per provinsi dan bulan yang memuat:

- kode dan nama provinsi (`province_code`, `province_name`),
- bulan (`month` format `YYYY-MM`),
- jumlah kasus dengue (`dengue_cases`),
- rerata suhu (`avg_temperature`),
- rerata kelembapan (`avg_humidity`),
- total presipitasi (`total_precipitation`),
- status kelengkapan data (`status`).

## Arsitektur Sistem

![Arsitektur Sistem ETL Dengue dan Cuaca](results/screenshots/arsitektur_pipeline.png)

<details>
<summary>Lihat diagram alur versi teks (Mermaid)</summary>

```mermaid
flowchart LR
    D["OpenDengue CSV + Metadata"] --> W["src/worker.py (q.dengue & q.weather)"]
    M["Open-Meteo Hourly JSON"] --> W
    S["src/scheduler.py (APScheduler)"] -->|"publish JSON"| EX["RabbitMQ Exchange: etl.jobs (topic)"]
    EX -->|"extract.dengue"| QD["q.dengue"]
    EX -->|"extract.weather"| QW["q.weather"]
    QD --> W
    QW --> W
    W -->|"upsert + ACK"| STG["MySQL: stg_dengue, stg_weather, job_log"]
    STG --> INT["src/integrator.py"]
    INT -->|"join anti-duplikat"| FACT["MySQL: fact_dengue_weather"]
```

</details>

### Contoh Alur Satu Batch

Contoh yang digunakan dalam proposal dan demo:

- **Provinsi**: Jawa Timur (`ID-JI`)
- **Bulan**: Januari 2023 (`2023-01`)
- **Titik Referensi Cuaca**: Surabaya (`-7.2575, 112.7521`)

Hasil integrasi satu batch untuk contoh di atas:

1. `parse_dengue.py` membaca record Jawa Timur `2023-01` (`dengue_cases = 1637`, sumber `WHOSEARO:WHOSEARO-IDN-2024-Y01-03`).
2. `parse_weather.py` mengagregasi 744 observasi per jam dari `ID-JI_2023-01.json` (`avg_temperature = 26.71 °C`, `avg_humidity = 84.08 %`, `total_precipitation = 254.7 mm`).
3. `integrator.py` menggabungkan kedua tabel staging menjadi 1 baris lengkap pada `fact_dengue_weather`.

---

## Panduan Instalasi & Menjalankan Sistem

![Panduan Instalasi dan Running Step-by-Step](results/screenshots/panduan_instalasi_running.png)

### Prasyarat

Siapkan di laptop sebelum memulai:

- **Git**
- **Python 3.10+** (proyek terverifikasi pada Python 3.14)
- **Docker Desktop** *(disarankan)* — atau instalasi lokal **RabbitMQ** dan **MySQL / MariaDB** jika tidak memakai Docker
- **VS Code** atau terminal PowerShell / Bash

---

### Langkah 1 — Clone Repository & Siapkan Environment Python

Jalankan dari terminal (PowerShell di Windows):

```powershell
git clone <url-repo-github-anda>
cd project-uas

# Buat dan aktifkan virtual environment
python -m venv .venv
.venv\Scripts\Activate.ps1

# Install seluruh dependensi Python
pip install -r requirements.txt
```

*(Jika memakai Linux/macOS, aktifkan venv dengan `source .venv/bin/activate`.)*

---

### Langkah 2 — Konfigurasi `.env` dan Jalankan Service (RabbitMQ + MySQL)

Salin template konfigurasi ke `.env`:

```powershell
Copy-Item .env.example .env
```

Isi bawaan `.env.example` sudah selaras dengan `docker-compose.yml`:

```text
RABBITMQ_HOST=localhost
RABBITMQ_PORT=5672
RABBITMQ_USER=guest
RABBITMQ_PASS=guest

MYSQL_HOST=localhost
MYSQL_PORT=3306
MYSQL_DATABASE=etl_dengue
MYSQL_USER=etl_user
MYSQL_PASSWORD=etl_password
```

#### Opsi A — Menggunakan Docker Compose (Disarankan)

```powershell
docker compose up -d
docker compose ps
```

Akses dashboard & database:
- **RabbitMQ Management Dashboard**: `http://localhost:15672` (login: `guest` / `guest`)
- **MySQL 8**: `localhost:3306`, database `etl_dengue`, user `etl_user`, password `etl_password`

> **Catatan Demo Lintas Laptop:** User bawaan `guest/guest` hanya diizinkan RabbitMQ dari `localhost`. Untuk keandalan demo UAS, jalankan seluruh container dan script Python di satu laptop (`localhost`). Jika ingin demo lintas laptop, buat user baru di RabbitMQ Management Dashboard dan buka port `5672` di firewall.

#### Opsi B — Tanpa Docker (RabbitMQ & MySQL/MariaDB Lokal)

Jika tidak menggunakan Docker (misalnya sudah terpasang RabbitMQ Service dan MariaDB/MySQL di Windows):

1. Pastikan service **RabbitMQ** berjalan di port `5672` (opsional aktifkan dashboard dengan `rabbitmq-plugins enable rabbitmq_management`).
2. Pastikan service **MySQL/MariaDB** berjalan di port `3306`, lalu buat database dan user sesuai `.env`:

```sql
CREATE DATABASE IF NOT EXISTS etl_dengue CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
CREATE USER IF NOT EXISTS 'etl_user'@'localhost' IDENTIFIED BY 'etl_password';
CREATE USER IF NOT EXISTS 'etl_user'@'127.0.0.1' IDENTIFIED BY 'etl_password';
GRANT ALL PRIVILEGES ON etl_dengue.* TO 'etl_user'@'localhost';
GRANT ALL PRIVILEGES ON etl_dengue.* TO 'etl_user'@'127.0.0.1';
FLUSH PRIVILEGES;
```

---

### Langkah 3 — Jalankan Pipeline ETL (Demo Interaktif)

Buka terminal terpisah di root folder `project-uas` (pastikan `.venv` sudah aktif di tiap terminal). **Jalankan worker terlebih dahulu** sebelum scheduler:

```powershell
# Terminal 1 — Worker 1 (melayani q.dengue dan q.weather)
python -m src.worker

# Terminal 2 — Worker 2 (opsional, untuk memproses antrean secara paralel / Skenario C)
python -m src.worker
```

Lalu jalankan scheduler pada terminal baru:

```powershell
# Terminal 3 — Mode demo scheduler (menerbitkan 1 batch setiap 10 detik)
python -m src.scheduler
```

Opsi perintah scheduler lain untuk pengujian cepat:

```powershell
# Kirim 1 batch contoh (Jawa Timur 2023-01) lalu keluar
python -m src.scheduler --demo-one

# Kirim 2 batch dengan jeda 2 detik lalu keluar
python -m src.scheduler --interval 2 --max-batches 2

# Kirim seluruh 120 batch (5 provinsi x 24 bulan = 240 job) sekaligus
python -m src.scheduler --once
```

Setelah worker memproses antrean dan mengirim `ACK`, jalankan integrator untuk menggabungkan tabel staging ke tabel akhir:

```powershell
# Terminal 4 — Integrasi staging ke fact_dengue_weather + ekspor CSV ke data/processed/
python -m src.integrator --export-csv
```

---

### Langkah 4 — Verifikasi Hasil di MySQL & RabbitMQ

Cek jumlah dan isi baris pada database MySQL/MariaDB:

```sql
USE etl_dengue;
SELECT COUNT(*) AS total_dengue FROM stg_dengue;
SELECT COUNT(*) AS total_weather FROM stg_weather;
SELECT COUNT(*) AS total_fact FROM fact_dengue_weather;
SELECT * FROM fact_dengue_weather ORDER BY province_code, month LIMIT 10;
```

Atau cek cepat lewat Python:

```powershell
python -c "from src.db import count_rows; print({t: count_rows(t) for t in ('stg_dengue','stg_weather','fact_dengue_weather','job_log')})"
```

---

### Langkah 5 — Menjalankan Benchmark (Skenario A, B, C)

Untuk membandingkan pemrosesan langsung 1 proses (**A**), RabbitMQ 1 worker (**B**), dan RabbitMQ 2 worker (**C**) pada 120 batch (240 job), masing-masing 3 kali pengulangan:

```powershell
python -m src.benchmark --runs 3
```

Hasil tersimpan otomatis ke `results/benchmark.csv`.

![Hasil Benchmark Performa ETL](results/screenshots/benchmark_chart.png)

Ringkasan hasil pengujian terukur (`120 batch / 240 job`, `3x run`, CPU 12 core, RAM 14.83 GB):

| Skenario | Konfigurasi | Durasi Median | Rentang Durasi | Baris Akhir | Konsistensi |
|---|---|---:|---:|---:|---|
| A | `direct_processing_one_process` | 10.12 dtk | 9.75 – 10.12 dtk | 120 | `True` |
| B | `rabbitmq_one_worker` | 10.24 dtk | 10.16 – 10.25 dtk | 120 | `True` |
| C | `rabbitmq_two_workers` | 3.98 dtk | 3.89 – 5.21 dtk | 120 | `True` |

---

### Langkah 6 — Menjalankan Jupyter Notebook

Seluruh notebook di `notebooks/` memanggil fungsi dari `src/` tanpa menduplikasi logika ETL:

```powershell
jupyter notebook
```

Urutan yang disarankan:
1. `notebooks/01_cek_data_dengue.ipynb` — audit snapshot OpenDengue & klasifikasi metadata definisi kasus.
2. `notebooks/02_cek_data_cuaca.ipynb` — audit JSON per jam Open-Meteo & agregasi bulanan.
3. `notebooks/03_etl_satu_batch.ipynb` — simulasi 1 batch (Jawa Timur `2023-01`), uji status parsial, & uji anti-duplikasi.
4. `notebooks/04_benchmark_worker.ipynb` — ringkasan tabel benchmark, grafik, & query `fact_dengue_weather`.

*(Atau eksekusi headless seluruh notebook via PowerShell: `Get-ChildItem notebooks\*.ipynb | ForEach-Object { jupyter nbconvert --to notebook --execute --inplace $_.FullName }`.)*

---

## Ringkasan Komponen Kode

| Komponen | Fungsi |
|---|---|
| `src/config.py` | Konfigurasi koneksi RabbitMQ/MySQL dari `.env` dan daftar batch provinsi-bulan. |
| `src/parse_dengue.py` | Membaca & menormalisasi CSV OpenDengue serta teks definisi kasus (`sourcedata`). |
| `src/parse_weather.py` | Mengurai JSON cuaca per jam Open-Meteo menjadi ringkasan bulanan. |
| `src/scheduler.py` | Deklarasi exchange/queue dan pengiriman job batch ke RabbitMQ (`APScheduler`). |
| `src/worker.py` | Worker serbaguna melayani `q.dengue` & `q.weather`, mengirim `ACK` setelah tulis MySQL. |
| `src/db.py` | Koneksi MySQL, inisialisasi 4 tabel (`stg_dengue`, `stg_weather`, `fact_dengue_weather`, `job_log`), dan upsert idempoten. |
| `src/integrator.py` | Menggabungkan hasil staging ke `fact_dengue_weather` (anti-duplikat) dan deteksi batch parsial. |
| `src/benchmark.py` | Menjalankan benchmark Skenario A (tanpa RabbitMQ), B (1 worker), dan C (2 worker). |

## Penyeragaman Istilah dengan Proposal

- Routing key & queue diseragamkan menggunakan **`extract.dengue` → `q.dengue`** dan **`extract.weather` → `q.weather`** (pada draf proposal awal Tabel 2.3 tertulis `extract.dbd` / `extract.cuaca`).
- Satu script `src/worker.py` melayani kedua antrean sesuai ketentuan benchmark Proposal §2.4 (*"setiap worker dapat melayani kedua antrean"*).

## Troubleshooting Singkat

- **RabbitMQ Management (`http://localhost:15672`) tidak bisa dibuka di Windows lokal**: jalankan `rabbitmq-plugins enable rabbitmq_management` sebagai Administrator, atau gunakan Docker Compose (`rabbitmq:3-management` sudah aktif otomatis).
- **Error `Authentication plugin 'auth_gssapi_client' not configured` saat konek MariaDB**: pastikan user `etl_user` sudah dibuat dengan `IDENTIFIED BY 'etl_password'` untuk host `localhost` dan `127.0.0.1` (lihat Opsi B Langkah 2).
- **Error `ModuleNotFoundError: No module named 'src'`**: pastikan menjalankan script dari folder root `project-uas` dengan format modul `python -m src.worker` (atau `python src/worker.py`).

## Struktur Repository

```text
project-uas/
├── README.md
├── PEMBAGIAN_TUGAS.md
├── GITHUB_WORKFLOW.md
├── project.yaml
├── docker-compose.yml
├── requirements.txt
├── .env.example
├── .gitignore
├── docs/
│   └── proposal.pdf
├── notebooks/
│   ├── 01_cek_data_dengue.ipynb
│   ├── 02_cek_data_cuaca.ipynb
│   ├── 03_etl_satu_batch.ipynb
│   └── 04_benchmark_worker.ipynb
├── src/
│   ├── __init__.py
│   ├── config.py
│   ├── parse_dengue.py
│   ├── parse_weather.py
│   ├── scheduler.py
│   ├── worker.py
│   ├── db.py
│   ├── integrator.py
│   └── benchmark.py
├── data/
│   ├── raw/
│   │   ├── opendengue/
│   │   └── openmeteo/
│   ├── processed/
│   └── README_data.md
└── results/
    ├── benchmark.csv
    └── screenshots/
        ├── arsitektur_pipeline.png
        ├── panduan_instalasi_running.png
        └── benchmark_chart.png
```

## Cara Menjelaskan Proyek dalam Satu Kalimat

Proyek ini menggabungkan data DBD/dengue dan data cuaca historis dengan pipeline ETL Python, lalu menggunakan RabbitMQ untuk membagi pekerjaan ke worker dan MySQL untuk menyimpan hasil akhir.
