# Workflow GitHub Kelompok

## Tujuan

Dokumen ini menjelaskan cara kerja kelompok di GitHub agar pekerjaan tidak tumpang tindih.

## Branch Utama

```text
main
```

Branch `main` hanya berisi versi stabil yang sudah bisa dijalankan atau dibaca.

## Branch Pekerjaan

Setiap anggota membuat branch sendiri.

```text
feature/data-parser
feature/rabbitmq-worker
feature/database-benchmark
docs/proposal-report
```

## Alur Kerja

1. Clone repository.
2. Buat branch sesuai tugas.
3. Kerjakan file pada bagian masing-masing.
4. Commit secara berkala.
5. Push ke GitHub.
6. Buat pull request.
7. Anggota lain membaca dan memberi masukan.
8. Merge ke `main` jika sudah aman.

## Contoh Perintah

```bash
git clone https://github.com/nama-kelompok/uas-etl-dengue-cuaca.git
cd uas-etl-dengue-cuaca
git checkout -b feature/data-parser
git add .
git commit -m "add initial dengue parser"
git push origin feature/data-parser
```

## Aturan Commit

Gunakan pesan commit singkat dan jelas.

Contoh baik:

```text
add opendengue parser
add openmeteo hourly parser
add rabbitmq producer
add mysql schema
update proposal background
```

Contoh kurang baik:

```text
update
fix
coba
revisi
final banget
```

## Checklist Sebelum Pull Request

- Kode bisa dijalankan.
- Notebook tidak error dari awal sampai akhir.
- File besar tidak perlu diunggah jika tidak diminta.
- Screenshot hasil demo disimpan di `results/screenshots/`.
- README diperbarui jika ada perubahan alur.
- Tidak ada password database yang ditulis langsung di kode.

## File Rahasia

Jangan commit file berikut jika berisi password atau konfigurasi lokal:

```text
.env
*.sqlite
*.db
```

Gunakan contoh:

```text
.env.example
```


## Workflow Docker

Docker Compose digunakan untuk menjalankan RabbitMQ dan MySQL.

### Menjalankan Service

```bash
docker compose up -d
```

### Melihat Status Container

```bash
docker compose ps
```

### Menghentikan Service

```bash
docker compose down
```

### Menghapus Volume Jika Perlu Reset Database

Gunakan hanya jika benar-benar ingin menghapus data database lokal.

```bash
docker compose down -v
```

### Urutan Demo yang Disarankan

1. Jalankan Docker Compose (`docker compose up -d`).
2. Buka RabbitMQ Dashboard (`http://localhost:15672`).
3. Pastikan MySQL aktif (`docker compose ps`).
4. Jalankan 1 atau 2 worker (`python -m src.worker`).
5. Jalankan scheduler (`python -m src.scheduler`).
6. Lihat job masuk ke queue (`q.dengue` dan `q.weather`).
7. Lihat worker memproses job dan mengirim ACK.
8. Jalankan integrator (`python -m src.integrator --export-csv`) dan cek hasil di MySQL.
9. Jalankan benchmark (`python -m src.benchmark --runs 3` / `notebooks/04_benchmark_worker.ipynb`).

### Catatan Penting

- Jangan menulis password asli di kode.
- Untuk demo lokal boleh memakai password sederhana yang didefinisikan di `docker-compose.yml`.
- Untuk dokumentasi, sertakan screenshot RabbitMQ, MySQL, log worker, dan hasil query.

## Isi Minimal Repository

```text
README.md
PEMBAGIAN_TUGAS.md
GITHUB_WORKFLOW.md
project.yaml
docs/proposal.pdf
notebooks/
src/
data/README_data.md
results/
requirements.txt
docker-compose.yml
.env.example
.gitignore
```
