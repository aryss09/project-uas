# Panduan Kerja Step-by-Step Kelompok 6 (ETL Dengue & Cuaca)

Dokumen ini menyusun langkah kerja konkret untuk **Anggota 1**, **Anggota 2**, **Anggota 3**, dan **Tugas Bersama**, yang diselaraskan langsung dengan:
1. **Naskah Ketentuan UAS** (Komputasi Berbasis Jaringan — Pipeline ETL, Job Scheduling, RabbitMQ Topic Exchange, RDBMS, Benchmark, dan Laporan PDF).
2. **Proposal Proyek** ([docs/proposal.pdf](docs/proposal.pdf) — Kelompok 6, S2 Informatika UNESA).
3. **Pembagian Peran & Workflow** ([PEMBAGIAN_TUGAS.md](PEMBAGIAN_TUGAS.md) & [GITHUB_WORKFLOW.md](GITHUB_WORKFLOW.md)).

---

## 0. Identitas, Jadwal, dan Korelasi Ketentuan Ujian

### Identitas Kelompok 6 ([docs/proposal.pdf](docs/proposal.pdf) hlm. i)
1. **Rokhis Rosyidi** (`26051905025`)
2. **Okyanto Agung Kurniawan** (`26051905031`)
3. **Arief Dwi Wibowo** (`26051905015`)

> **Catatan:** Pada Tabel 2.7 di `docs/proposal.pdf`, kolom nama masih bertuliskan `1 · [nama]`, `2 · [nama]`, `3 · [nama]`. Segera sepakati siapa memegang peran Anggota 1, 2, dan 3 lalu lengkapi saat revisi proposal.

### Korelasi 6 Komponen Soal UAS dengan Sistem Ini
| Komponen Soal UAS | Implementasi di Proyek | Referensi Proposal |
|---|---|---|
| **1. Datadump/Dataset (1–2 tahun)** | Snapshot 2 tahun (`2022–2023`, 24 bulan) untuk 5 provinsi (`ID-JI`, `ID-JK`, `ID-JB`, `ID-JT`, `ID-BA` = 120 batch) dari **OpenDengue** & **Open-Meteo** | §1.1, §1.2, §2.1 |
| **2. Periodic (Job Scheduling)** | `APScheduler` (`BlockingScheduler`) menerbitkan batch secara berkala (default setiap 10 detik saat demo) | §2.3 |
| **3. Reader/Parser (Extract)** | Membaca multiformat: CSV kasus (`opendengue_indonesia.csv`), teks metadata (`sourcedata_indonesia.csv`), dan JSON deret waktu per jam (`openmeteo/*.json`) | §2.1 Tabel 2.1, §2.2 |
| **4. Pre-processor (Transform)** | Standarisasi nama/kode provinsi & bulan `YYYY-MM`, agregasi cuaca per jam ke bulanan, klasifikasi teks definisi kasus (rule-based NLP sederhana), dan penggabungan per `(province_code, month)` | §2.2 |
| **5. Feeder (Load)** | Penyimpanan ke **MySQL/MariaDB** pada tabel staging (`stg_dengue`, `stg_weather`), log (`job_log`), dan tabel akhir (`fact_dengue_weather`) + ekspor CSV | §2.2 Tabel 2.2, §2.3 |
| **6. Message Queue (RabbitMQ)** | Topic Exchange `etl.jobs` dengan routing key `extract.dengue` → `q.dengue` dan `extract.weather` → `q.weather`, disertai mekanisme `ACK` setelah tulis DB | §2.3 Tabel 2.3 |

### Catatan Sinkronisasi Proposal vs Implementasi Kode
- **Nama Routing Key & Queue:** Di Proposal Tabel 2.3 tertulis `extract.dbd → q.dbd` dan `extract.cuaca → q.cuaca`, sedangkan di kode final sudah diseragamkan ke bahasa Inggris menjadi **`extract.dengue → q.dengue`** dan **`extract.weather → q.weather`**. Gunakan nama terbaru ini di revisi proposal dan laporan akhir.
- **Topologi Demo:** Proposal §2.3 menyebut skenario opsi lintas perangkat (worker di laptop berbeda), sementara [README.md](README.md) menyarankan demo satu laptop (`localhost`) demi keandalan. Catat topologi aktual yang benar-benar dipakai saat demo di laporan akhir.

---

## 1. Gambaran Besar Alur Sistem (Wajib Dipahami Semua Anggota)

```text
[OpenDengue CSV + Metadata] ──┐
                              ├──► Worker (src/worker.py) ──► MySQL Staging (stg_dengue, stg_weather, job_log)
[Open-Meteo Hourly JSON] ─────┘         ▲                           │
                                        │ (consume + ACK)           ▼
[Scheduler (src/scheduler.py)] ──► RabbitMQ (etl.jobs / topic)  Integrator (src/integrator.py)
  kirim batch JSON berkala          ├── q.dengue  (extract.dengue)  │
                                    └── q.weather (extract.weather) ▼
                                                               MySQL Final (fact_dengue_weather)
```

---

## 2. Tugas Anggota 1 — Data Source, Audit Data, & Parser

**Korelasi Proposal:** BAB I (§1.1–1.2), BAB II (§2.1 Tabel 2.1, §2.2 Extract & Transform), Tabel 2.5 skenario *Tiga bentuk input*, dan Kriteria Penilaian **Real-world problem** & **Multimodality** (Tabel 2.9).

### File Tanggung Jawab Anggota 1
- `data/README_data.md`
- `src/parse_dengue.py`
- `src/parse_weather.py`
- `notebooks/01_cek_data_dengue.ipynb`
- `notebooks/02_cek_data_cuaca.ipynb`

### Langkah Kerja Step-by-Step (Anggota 1)

1. **Pahami konteks domain & batasan masalah (untuk paparan Latar Belakang)**
   - Pahami perbedaan istilah *dengue* (dataset internasional) vs *DBD* (istilah umum di Indonesia).
   - Pahami bahwa fokus proyek adalah **rekayasa pipeline integrasi data**, bukan memprediksi atau membuktikan hubungan kausal cuaca terhadap DBD.

2. **Audit data mentah OpenDengue (`CSV` + `Teks Metadata`)**
   - Periksa file `data/raw/opendengue/opendengue_indonesia.csv` dan `data/raw/opendengue/sourcedata_indonesia.csv`.
   - Buka dan jalankan seluruh sel di `notebooks/01_cek_data_dengue.ipynb` dari awal sampai akhir.
   - Pastikan Anda memahami temuan audit di `data/README_data.md`:
     - Contoh batch awal **Jawa Timur (`ID-JI`) `2023-01`** memiliki `dengue_cases = 1637` dengan sumber `WHOSEARO-IDN-2024-Y01-03`.
     - Ada nama provinsi terpotong di data mentah (mis. `KALIMANTAN SELATA`, `SULAWESI SELATA`, `SUMATERA SELATA`, `D.I YOGYA`) dan kesamaan `RNE_iso_code` pada provinsi pemekaran.

3. **Pahami & uji parser dengue (`src/parse_dengue.py`)**
   - Pelajari 3 fungsi transformasi utama:
     - `normalize_province()`: memetakan variasi/pemotongan nama mentah ke kode kanonik (mis. `ID-JI`, `Jawa Timur`).
     - `normalize_month()`: menormalisasi tanggal ke format `YYYY-MM`.
     - `classify_case_definition()`: pengolahan teks sederhana (*rule-based* keyword matching) terhadap `case_definition_original` untuk membedakan `dhf_clinical` (`verified`) vs `total_dengue_mixed` (`needs_review`).
   - Uji fungsi parser langsung dari terminal:
     ```powershell
     python -c "from src.parse_dengue import extract_dengue_record; print(extract_dengue_record('ID-JI', '2023-01'))"
     ```

4. **Audit data mentah & uji parser cuaca (`JSON per jam`)**
   - Periksa kelengkapan 120 file JSON di `data/raw/openmeteo/` (5 provinsi × 24 bulan tahun 2022–2023).
   - Jalankan seluruh sel di `notebooks/02_cek_data_cuaca.ipynb`.
   - Pelajari `parse_weather_json()` di `src/parse_weather.py`:
     - Validasi panjang array `time`, `temperature_2m`, `relative_humidity_2m`, `precipitation`.
     - Agregasi data per jam (672 / 720 / 744 jam) menjadi `avg_temperature`, `avg_humidity`, `total_precipitation`, serta `weather_quality_status` (`complete` / `incomplete` / `missing`).
   - Uji fungsi parser cuaca dari terminal:
     ```powershell
     python -c "from src.parse_weather import extract_weather_record; print(extract_weather_record('ID-JI', '2023-01'))"
     ```

5. **Siapkan bukti & materi presentasi Anggota 1**
   - Siapkan contoh data sebelum vs sesudah transformasi (CSV mentah, JSON per jam mentah, teks definisi kasus mentah → hasil record terstruktur) untuk **Tabel 2.5** dan **Lampiran Laporan**.
   - Kuasai penjelasan lisan saat seminar:
     - Apa itu dengue vs DBD dan kenapa dua sumber data ini tidak bisa langsung di-`JOIN`.
     - Bagaimana sistem menangani **3 bentuk input berbeda** (*multimodality*: CSV, JSON time-series, teks metadata).

---

## 3. Tugas Anggota 2 — Scheduler, RabbitMQ, Worker, & Environment

**Korelasi Proposal:** BAB II (§2.3 Penjadwalan dan RabbitMQ, Tabel 2.3 Perutean job ke antrean, Tabel 2.4 bagian *Scheduler dan pengirim* & *Worker dan parser*, Tabel 2.5 skenario *Jadwal dan routing*), dan Kriteria Penilaian **Clarity** (Tabel 2.9).

### File Tanggung Jawab Anggota 2
- `src/scheduler.py`
- `src/worker.py`
- `docker-compose.yml`
- `requirements.txt`
- `.env.example`

### Langkah Kerja Step-by-Step (Anggota 2)

1. **Siapkan & verifikasi infrastruktur RabbitMQ + MySQL**
   - Jika memakai Docker: jalankan `docker compose up -d` lalu `docker compose ps`.
   - Jika memakai instalasi lokal Windows (seperti setup saat ini): pastikan service RabbitMQ (port `5672`, management `15672`) dan MySQL/MariaDB (port `3306`) aktif, serta file `.env` sudah sesuai `.env.example`.
   - Buka RabbitMQ Management Dashboard di `http://localhost:15672` (login `guest` / `guest`).

2. **Pahami kontrak pesan JSON & topologi RabbitMQ**
   - Pelajari `build_batch()` di `src/config.py` dan `setup_topology()` di `src/scheduler.py`:
     - **Exchange:** `etl.jobs` dengan tipe `topic` (`durable=True`).
     - **Queue & Binding:**
       - `extract.dengue` → masuk ke queue `q.dengue`
       - `extract.weather` → masuk ke queue `q.weather`
   - Pahami isi payload JSON untuk kedua jenis job (mengandung `job_id`, `batch_id`, `province_code`, `month`, `task`, `input_path`, dll.).

3. **Uji Scheduler (`src/scheduler.py`) dalam berbagai mode**
   - Jalankan dulu pengiriman 1 batch contoh (`ID-JI` `2023-01`) **tanpa menyalakan worker** agar terlihat job masuk ke queue di dashboard RabbitMQ:
     ```powershell
     python -m src.scheduler --demo-one
     ```
   - Cek di `http://localhost:15672` tab **Queues**: pastikan `q.dengue` = 1 pesan dan `q.weather` = 1 pesan.
   - Uji juga mode periodik `APScheduler`:
     ```powershell
     python -m src.scheduler --interval 2 --max-batches 3
     ```

4. **Uji Worker (`src/worker.py`) & mekanisme ACK**
   - Jalankan worker:
     ```powershell
     python -m src.worker
     ```
   - Amati log terminal: worker mengambil job dari `q.dengue` dan `q.weather`, memanggil parser + menyimpan ke MySQL, baru memanggil `channel.basic_ack(...)`.
   - Pahami mengapa `basic_qos(prefetch_count=1)` penting: agar beban dibagi adil saat ada 2 worker berjalan bersamaan (`python -m src.worker` di 2 terminal).

5. **Uji skenario ketahanan antrean (untuk menjawab pertanyaan dosen)**
   - Simulasikan hanya 1 batch dikirim, perhatikan bahwa jika antrean cuaca penuh/tertunda, `q.dengue` tetap dapat dikerjakan tanpa saling mengunci karena dipisah oleh routing key.
   - Periksa apabila payload gagal diproses, worker mencatat status `failed` di `job_log` dan mengirim `basic_nack(..., requeue=False)` agar tidak infinite loop.

6. **Siapkan bukti & materi presentasi Anggota 2**
   - Ambil screenshot ke `results/screenshots/`:
     1. RabbitMQ Management Dashboard tab **Exchanges** (`etl.jobs`) dan **Queues** (`q.dengue`, `q.weather` beserta binding-nya).
     2. Terminal scheduler menerbitkan job berkala (`APScheduler`).
     3. Terminal worker menerima job dan mencetak `ACK`.
   - Kuasai penjelasan lisan saat seminar:
     - Peran `APScheduler` untuk akuisisi berkala.
     - Konsep `Exchange (topic)` → `Routing Key` → `Binding` → `Queue` → `Worker`.
     - Kenapa `ACK` baru dikirim **setelah** data berhasil ditulis ke MySQL.

---

## 4. Tugas Anggota 3 — Database MySQL, Integrator, Benchmark, & Dokumentasi

**Korelasi Proposal:** BAB II (§2.2 Load & Tabel 2.2, Tabel 2.4 bagian *Integrator dan query*, Tabel 2.5 skenario *Integrasi dan pengulangan* & *Sumber belum tersedia*, §2.4 Rancangan benchmark Tabel 2.6 Skenario A/B/C), dan Kriteria Penilaian **Clarity** & **Report** (Tabel 2.9).

### File Tanggung Jawab Anggota 3
- `src/config.py`
- `src/db.py`
- `src/integrator.py`
- `src/benchmark.py`
- `notebooks/03_etl_satu_batch.ipynb`
- `notebooks/04_benchmark_worker.ipynb`
- `results/benchmark.csv`

### Langkah Kerja Step-by-Step (Anggota 3)

1. **Verifikasi skema database MySQL (`src/db.py`)**
   - Pastikan database `etl_dengue` dan user `etl_user` sudah ada di MySQL/MariaDB.
   - Jalankan inisialisasi skema dan pahami fungsi 4 tabel:
     - `stg_dengue`: hasil extract/transform data dengue (`PRIMARY KEY (province_code, month)`).
     - `stg_weather`: hasil extract/transform data cuaca (`PRIMARY KEY (province_code, month)`).
     - `fact_dengue_weather`: tabel gabungan akhir (`PRIMARY KEY (province_code, month)`).
     - `job_log`: catatan status setiap job (`success`, `failed`, `partial`).
   - Pahami fungsi `upsert_rows()` (`INSERT ... ON DUPLICATE KEY UPDATE`): inilah mekanisme **idempoten / anti-duplikasi** jika job yang sama dijalankan ulang.

2. **Uji Integrator & deteksi batch parsial (`src/integrator.py`)**
   - Jalankan integrator dan ekspor CSV:
     ```powershell
     python -m src.integrator --export-csv
     ```
   - Pahami logika `run_integration()` di `src/integrator.py`:
     - Mengambil `stg_dengue` dan `stg_weather`, lalu mencocokkan berdasarkan `(province_code, month)`.
     - Jika baru salah satu sumber tersedia, batch **tidak** dipaksa masuk ke `fact_dengue_weather`, melainkan dicatat sebagai `partial_missing_weather` / `partial_missing_dengue` di `job_log`.
     - Jika keduanya lengkap, di-upsert ke `fact_dengue_weather` dan diekspor ke `data/processed/`.

3. **Jalankan & validasi `notebooks/03_etl_satu_batch.ipynb`**
   - Jalankan seluruh sel untuk membuktikan pengujian fungsional pada Proposal Tabel 2.5:
     - Simulasi 1 batch (`ID-JI` `2023-01`).
     - Uji kondisi parsial saat salah satu staging belum ada.
     - Uji pengulangan job (jumlah baris di `fact_dengue_weather` tetap 1, tidak menduplikasi).

4. **Jalankan & analisis Benchmark Skenario A, B, C (`src/benchmark.py`)**
   - Pastikan tidak ada worker lain yang sedang berjalan di terminal lain, lalu jalankan:
     ```powershell
     python -m src.benchmark --runs 3
     ```
   - Pahami apa yang diukur pada `120 batch` (`240 job`):
     - **Skenario A (`direct_processing_one_process`)**: acuan baseline tanpa RabbitMQ.
     - **Skenario B (`rabbitmq_one_worker`)**: memakai RabbitMQ dengan 1 worker.
     - **Skenario C (`rabbitmq_two_workers`)**: memakai RabbitMQ dengan 2 worker paralel.
   - Cek file output `results/benchmark.csv`: pastikan seluruh baris memiliki `fact_rows = 120`, `total_dengue_cases = 122613`, dan `consistency_ok = True`.
   - Jalankan seluruh sel di `notebooks/04_benchmark_worker.ipynb` untuk menghasilkan grafik perbandingan durasi & tabel ringkasan statistik (median, min, max, speedup).

5. **Verifikasi query hasil akhir di MySQL**
   - Jalankan pengecekan baris lewat MySQL client atau Python:
     ```powershell
     python -c "from src.db import count_rows; print({t: count_rows(t) for t in ('stg_dengue','stg_weather','fact_dengue_weather','job_log')})"
     ```
   - Ambil screenshot hasil `SELECT * FROM fact_dengue_weather ORDER BY province_code, month LIMIT 10;` untuk lampiran laporan.

6. **Siapkan bukti & materi presentasi Anggota 3**
   - Simpan screenshot tabel MySQL & hasil query akhir ke `results/screenshots/`.
   - Kuasai penjelasan lisan saat seminar:
     - Bagaimana data staging digabung dan mengapa tidak terjadi duplikasi saat job diulang.
     - Bagaimana memverifikasi konsistensi data (`checksum`, `fact_rows = 120`) sebelum membandingkan kecepatan di benchmark.
     - Analisis hasil performa: keuntungan paralelisasi 2 worker pada Skenario C dibandingkan 1 proses/1 worker.

---

## 5. Tugas yang Dikerjakan Bersama (Seluruh Anggota)

Bagian ini wajib dikerjakan dan dicek bersama oleh **Anggota 1 + 2 + 3** sesuai jadwal **Tabel 2.8 di Proposal**:

### A. Kolaborasi GitHub (Sepanjang Proyek — [GITHUB_WORKFLOW.md](GITHUB_WORKFLOW.md))
1. Setiap anggota bekerja di branch masing-masing (`feature/data-parser`, `feature/rabbitmq-worker`, `feature/database-benchmark`, `docs/proposal-report`).
2. **Jangan pernah commit `.env`** (gunakan `.env.example`).
3. Sebelum merge ke `main`, pastikan seluruh script dan 4 file `.ipynb` berjalan tanpa error.

### B. Uji Integrasi End-to-End & Gladi Demo Bersama
Lakukan simulasi demo penuh bersama-sama dengan urutan:
1. Nyalakan RabbitMQ dan MySQL.
2. Buka RabbitMQ Management (`http://localhost:15672`).
3. Jalankan 2 worker di 2 terminal terpisah (`python -m src.worker`).
4. Jalankan scheduler mode demo (`python -m src.scheduler --interval 3 --max-batches 5` atau `--once`).
5. Tunjukkan pesan masuk ke `q.dengue` dan `q.weather`, lalu diproses worker hingga `ACK`.
6. Jalankan `python -m src.integrator --export-csv` dan tampilkan hasil di MySQL (`fact_dengue_weather`).
7. *(Opsional sesuai Proposal §2.3)* Jika ingin mendemonstrasikan **lintas laptop**, buat user non-`guest` di RabbitMQ Management, buka firewall port `5672`/`3306`, lalu arahkan `RABBITMQ_HOST` dan `MYSQL_HOST` di `.env` laptop worker ke IP laptop utama.

### C. Milestone 1 — Kemajuan Tertulis & Revisi Proposal (`9–10 Desember 2026`)
- [ ] Isi nama anggota secara eksplisit pada Tabel 2.7 di proposal revisi.
- [ ] Seragamkan penulisan `extract.dbd/cuaca` menjadi `extract.dengue/weather` agar cocok 100% dengan kode.
- [ ] Lampirkan bukti audit data awal (`01`, `02`), contoh 1 batch (`03`), dan konfigurasi antrean RabbitMQ.

### D. Milestone 2 — Revisi Kemajuan & Kelengkapan Repositori (`16 Desember 2026`)
- [ ] Pastikan seluruh 4 notebook di `notebooks/` sudah dieksekusi bersih (`Run All` sukses dan output tersimpan).
- [ ] Kumpulkan screenshot bukti demo aktual (RabbitMQ dashboard, log worker, query MySQL, hasil benchmark) di `results/screenshots/`.
- [ ] Pastikan `README.md` mencerminkan cara menjalankan dan angka benchmark terbaru di `results/benchmark.csv`.

### E. Milestone 3 — Penyusunan Laporan Akhir PDF & Seminar Hasil (`16–17 Desember 2026`)
Saat ini folder `docs/` baru memiliki `docs/proposal.pdf` dan **belum memiliki `docs/laporan.pdf`**. Susun bersama `docs/laporan.pdf` sesuai **Spesifikasi Laporan di Soal UAS**:
1. **Judul**
2. **Daftar Isi**
3. **Substansi Utama**:
   - Latar belakang & proses bisnis studi kasus (Anggota 1).
   - Ulasan sistem secara umum, tahapan ETL, & bagian inti program — Scheduler, Topic Exchange RabbitMQ, Worker, Parser, MySQL (Anggota 1, 2, 3).
   - Hasil pemrosesan data (`stg_dengue`, `stg_weather`, `fact_dengue_weather`) + pengujian fungsional (Anggota 3).
   - **Ulasan performa (performance benchmark)** Skenario A vs B vs C sebagai bukti manfaat messaging & concurrency (Anggota 3).
4. **Lampiran**:
   - Potongan source code inti, screenshot RabbitMQ, log worker, query MySQL, dan grafik benchmark.
   - **Formulir pernyataan penggunaan Generative / Agentic AI** (wajib dilengkapi sesuai catatan di `docs/proposal.pdf` hlm. 13).
5. **Daftar Pustaka**

### Checklist Kesiapan Seminar Hasil (`16–17 Desember 2026`)
- [ ] Repositori GitHub rapi, publik/dapat diakses dosen, link dikumpulkan ketua kelompok ke Google Form.
- [ ] `docs/proposal.pdf` (revisi) dan `docs/laporan.pdf` sudah tersedia di folder `docs/`.
- [ ] Semua 4 `.ipynb` berjalan tanpa error.
- [ ] Setiap anggota bisa mendemokan sistem di laptopnya dan menjawab pertanyaan teknis sesuai perannya masing-masing.
