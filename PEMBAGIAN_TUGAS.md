# Pembagian Kerja Kelompok

## Prinsip Pembagian

Proyek dibagi menjadi tiga bagian agar setiap anggota memiliki tanggung jawab yang jelas.

- Anggota 1 fokus pada data dan pemahaman sumber.
- Anggota 2 fokus pada antrean kerja, scheduler, RabbitMQ, dan worker.
- Anggota 3 fokus pada database, integrasi akhir, benchmark, dan dokumentasi hasil.

Setiap anggota wajib memahami alur besar proyek, tetapi hanya bertanggung jawab utama pada bagian masing-masing.

---

## Anggota 1: Data Source dan Parser

### Fokus Utama

Memastikan data yang digunakan benar, dapat diakses, dan dapat dibaca oleh program.

### Tanggung Jawab

1. Mengecek OpenDengue sebagai sumber data kasus dengue.
2. Mengecek Open-Meteo sebagai sumber data cuaca historis.
3. Menentukan contoh data awal:
   - Jawa Timur
   - Januari 2023
4. Membuat parser untuk membaca data kasus dengue.
5. Membuat parser untuk membaca data cuaca.
6. Menjelaskan perbedaan struktur data:
   - tabel kasus,
   - JSON cuaca per jam,
   - metadata definisi kasus.
7. Mencatat sumber data, tanggal akses, dan catatan keterbatasan.

### File yang Dikerjakan

```text
notebooks/01_cek_data_dengue.ipynb
notebooks/02_cek_data_cuaca.ipynb
src/parse_dengue.py
src/parse_weather.py
data/README_data.md
```

### Output yang Harus Ada

- Contoh data mentah OpenDengue.
- Contoh data mentah Open-Meteo.
- Penjelasan apakah data Jawa Timur Januari 2023 tersedia.
- Tabel hasil pembacaan awal.
- Catatan definisi kasus dengue dari metadata.
- Screenshot atau bukti akses sumber data.

### Yang Dipresentasikan

Anggota 1 menjelaskan:

- apa itu dengue dan hubungannya dengan DBD,
- dari mana data kasus diambil,
- dari mana data cuaca diambil,
- kenapa dua data tersebut tidak langsung bisa digabung,
- bagaimana program membaca data mentah.

---

## Anggota 2: Scheduler, RabbitMQ, dan Worker

### Fokus Utama

Membuat alur pekerjaan terjadwal dan membagi job ke worker menggunakan RabbitMQ.

### Tanggung Jawab

1. Membuat scheduler Python.
2. Membuat producer untuk mengirim job ke RabbitMQ.
3. Membuat exchange dan queue.
4. Menentukan routing key dan binding.
5. Membuat worker dengue.
6. Membuat worker cuaca.
7. Memastikan job masuk ke antrean yang tepat.
8. Memastikan worker mengirim ACK setelah pekerjaan selesai.
9. Menyiapkan konfigurasi Docker Compose jika digunakan.

### File yang Dikerjakan

```text
src/scheduler.py      # deklarasi exchange/queue, publish job, dan APScheduler
src/worker.py         # satu worker yang melayani q.dengue & q.weather
docker-compose.yml
requirements.txt
```

> **Catatan Desain Minimal:** Satu file `src/worker.py` melayani kedua queue (`q.dengue` dan `q.weather`) sehingga memenuhi syarat benchmark Proposal §2.4 (1 worker vs 2 worker) tanpa menduplikasi kode RabbitMQ.

### Rancangan Queue

```text
Exchange: etl.jobs
Type: topic

Routing key:
- extract.dengue -> q.dengue
- extract.weather -> q.weather
```

### Contoh Isi Job (Kontrak Payload JSON)

```json
{
  "job_id": "job-2023-01-ID-JI-dengue",
  "batch_id": "batch-2023-01-ID-JI",
  "source": "opendengue",
  "province_code": "ID-JI",
  "province_name": "Jawa Timur",
  "month": "2023-01",
  "task": "extract_dengue",
  "input_path": "data/raw/opendengue/opendengue_indonesia.csv"
}
```

```json
{
  "job_id": "job-2023-01-ID-JI-weather",
  "batch_id": "batch-2023-01-ID-JI",
  "source": "openmeteo",
  "province_code": "ID-JI",
  "province_name": "Jawa Timur",
  "month": "2023-01",
  "task": "extract_weather",
  "latitude": -7.2575,
  "longitude": 112.7521,
  "input_path": "data/raw/openmeteo/ID-JI_2023-01.json"
}
```

### Output yang Harus Ada

- Job berhasil dikirim ke RabbitMQ.
- Queue `q.dengue` dan `q.weather` terlihat di RabbitMQ dashboard.
- Worker mengambil job dari antrean.
- Log worker menunjukkan job diproses.
- ACK dikirim setelah job selesai.
- Screenshot RabbitMQ dashboard.

### Yang Dipresentasikan

Anggota 2 menjelaskan:

- apa fungsi scheduler,
- apa fungsi RabbitMQ,
- apa itu exchange, queue, routing key, dan binding,
- bagaimana worker mengambil pekerjaan,
- bagaimana sistem tetap berjalan walaupun salah satu job menunggu di antrean.

---

## Anggota 3: Database, Integrasi, Benchmark, dan Dokumentasi

### Fokus Utama

Menyimpan hasil pemrosesan, menggabungkan data, menguji hasil, dan menyiapkan laporan akhir.

### Tanggung Jawab

1. Membuat skema database MySQL.
2. Membuat tabel staging untuk data kasus.
3. Membuat tabel staging untuk data cuaca.
4. Membuat tabel hasil akhir.
5. Membuat integrator untuk menggabungkan data berdasarkan provinsi dan bulan.
6. Mencegah duplikasi data dengan kunci unik.
7. Membuat notebook ETL satu batch.
8. Menjalankan benchmark:
   - pemrosesan langsung,
   - RabbitMQ satu worker,
   - RabbitMQ dua worker.
9. Menyusun hasil benchmark.
10. Mengumpulkan screenshot, log, dan bukti hasil query.
11. Membantu finalisasi laporan dan README.

### File yang Dikerjakan

```text
src/config.py         # konfigurasi bersama (koneksi & daftar batch)
src/db.py
src/integrator.py
src/benchmark.py
notebooks/03_etl_satu_batch.ipynb
notebooks/04_benchmark_worker.ipynb
results/benchmark.csv
results/screenshots/
docs/laporan.pdf
```

### Rancangan Tabel Database

```sql
CREATE TABLE IF NOT EXISTS stg_dengue (
    province_code VARCHAR(20) NOT NULL,
    province_name VARCHAR(100) NOT NULL,
    month CHAR(7) NOT NULL,
    dengue_cases INT NULL,
    source_name VARCHAR(100),
    case_definition_raw TEXT,
    case_definition_category VARCHAR(50),
    review_status VARCHAR(30),
    batch_id VARCHAR(100),
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (province_code, month)
);
```

```sql
CREATE TABLE IF NOT EXISTS stg_weather (
    province_code VARCHAR(20) NOT NULL,
    province_name VARCHAR(100) NOT NULL,
    month CHAR(7) NOT NULL,
    avg_temperature DOUBLE NULL,
    avg_humidity DOUBLE NULL,
    total_precipitation DOUBLE NULL,
    valid_hour_count INT NOT NULL,
    weather_quality_status VARCHAR(30),
    batch_id VARCHAR(100),
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (province_code, month)
);
```

```sql
CREATE TABLE IF NOT EXISTS fact_dengue_weather (
    province_code VARCHAR(20) NOT NULL,
    province_name VARCHAR(100) NOT NULL,
    month CHAR(7) NOT NULL,
    dengue_cases INT NULL,
    avg_temperature DOUBLE NULL,
    avg_humidity DOUBLE NULL,
    total_precipitation DOUBLE NULL,
    status VARCHAR(30) NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (province_code, month)
);
```

```sql
CREATE TABLE IF NOT EXISTS job_log (
    job_id VARCHAR(120) PRIMARY KEY,
    batch_id VARCHAR(100) NOT NULL,
    task VARCHAR(40) NOT NULL,
    status VARCHAR(30) NOT NULL,
    error_message TEXT NULL,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);
```

### Output yang Harus Ada

- Data staging dengue berhasil tersimpan.
- Data staging cuaca berhasil tersimpan.
- Data akhir berhasil terbentuk satu baris per provinsi-bulan.
- Query hasil akhir dapat ditampilkan.
- Benchmark 1 worker dan 2 worker tercatat.
- File `benchmark.csv` terisi.
- Screenshot hasil query dan benchmark tersedia.

### Yang Dipresentasikan

Anggota 3 menjelaskan:

- bagaimana hasil worker disimpan,
- bagaimana dua data digabung,
- bagaimana duplikasi dicegah,
- bagaimana hasil akhir dibuktikan dengan query,
- bagaimana benchmark dilakukan,
- apa manfaat penggunaan RabbitMQ berdasarkan hasil pengujian.

---


---

## Pembagian Tanggung Jawab Docker

Docker digunakan untuk menjalankan RabbitMQ dan MySQL tanpa instalasi manual di laptop. Pada tahap awal, script Python tetap dijalankan manual dari terminal atau VS Code.

### Anggota 1

Anggota 1 tidak bertanggung jawab utama pada Docker, tetapi wajib memastikan path data dan file mentah dapat dibaca oleh script Python ketika RabbitMQ dan MySQL berjalan.

Tugas terkait Docker:

- memastikan folder `data/raw/` tersedia,
- memastikan file contoh dapat dibaca dari laptop,
- membantu menguji apakah worker bisa menemukan file input.

### Anggota 2

Anggota 2 bertanggung jawab utama pada Docker Compose dan RabbitMQ.

Tugas terkait Docker:

- membuat `docker-compose.yml`,
- menjalankan RabbitMQ melalui Docker,
- membuka RabbitMQ Management di `http://localhost:15672`,
- membuat atau memeriksa exchange `etl.jobs`,
- membuat atau memeriksa queue `q.dengue` dan `q.weather`,
- memastikan routing key berjalan sesuai rancangan.

File yang dikerjakan:

```text
docker-compose.yml
src/scheduler.py
src/worker.py
```

Bukti yang disiapkan:

- screenshot container RabbitMQ aktif,
- screenshot RabbitMQ dashboard,
- screenshot queue `q.dengue` dan `q.weather`,
- log worker menerima job.

### Anggota 3

Anggota 3 bertanggung jawab memastikan MySQL di Docker dapat menerima hasil ETL.

Tugas terkait Docker:

- menjalankan MySQL melalui Docker,
- membuat database `etl_dengue`,
- membuat tabel staging dan tabel final,
- memastikan script Python bisa konek ke MySQL,
- menyiapkan query hasil akhir,
- menyiapkan benchmark.

File yang dikerjakan:

```text
src/config.py
src/db.py
src/integrator.py
src/benchmark.py
notebooks/03_etl_satu_batch.ipynb
notebooks/04_benchmark_worker.ipynb
results/benchmark.csv
```

Bukti yang disiapkan:

- screenshot container MySQL aktif,
- screenshot tabel berhasil dibuat,
- screenshot query hasil akhir,
- file benchmark.

### Tanggung Jawab Bersama

Semua anggota wajib bisa menjalankan perintah berikut:

```bash
docker compose up -d
docker compose ps
docker compose down
```

Semua anggota juga wajib memahami bahwa RabbitMQ dan MySQL tidak di-install langsung di laptop, tetapi berjalan di dalam container Docker.

## Ringkasan Pembagian

| Anggota | Fokus | Bukti Utama |
|---|---|---|
| Anggota 1 | Data dan parser | Contoh data mentah dan hasil pembacaan |
| Anggota 2 | Scheduler, RabbitMQ, worker | Log job, queue, worker, dan ACK |
| Anggota 3 | Database, integrasi, benchmark | Query hasil akhir dan benchmark |

---

## Aturan Kerja Kelompok

1. Semua perubahan kode dilakukan melalui GitHub.
2. Setiap anggota membuat branch sesuai tugas.
3. Commit harus memakai pesan yang jelas.
4. Jangan menghapus file anggota lain tanpa diskusi.
5. Semua hasil penting harus disimpan di folder `results/`.
6. Screenshot demo disimpan di `results/screenshots/`.
7. Proposal dan laporan PDF disimpan di `docs/`.

## Contoh Nama Branch

```text
feature/data-parser
feature/rabbitmq-worker
feature/database-benchmark
docs/proposal-report
```

## Contoh Commit Message

```text
add opendengue parser
add openmeteo weather parser
add rabbitmq producer and queue binding
add worker for dengue extraction
add mysql schema and integration query
add benchmark result for one and two workers
update proposal and README
```
