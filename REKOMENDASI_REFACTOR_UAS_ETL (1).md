# Rekomendasi Refactoring UAS — Minimum Viable UAS Project

**Project:** Agregasi Data Kasus Dengue dan Cuaca Bulanan di Indonesia  
**Mata kuliah:** Komputasi Berbasis Jaringan — S2 Informatika UNESA  
**Basis:** `project-uas-mainnan.zip`, commit `0bc4f5082bd8fa4c12bc589ba1436f5a663d1e0d`  
**Tujuan dokumen:** Instruksi kerja untuk Codex/Antigravity dan panduan belajar tiga anggota kelompok.

## 1. Mandat utama untuk AI coding agent

Refactor repository yang sudah ada, bukan membuat project baru. Prioritas tertinggi adalah kepatuhan terhadap ketentuan UAS dan kemampuan mahasiswa menjelaskan setiap fungsi saat bedah kode. Jangan mengejar arsitektur production-ready atau jumlah baris minimum dengan mengorbankan keterbacaan. Gunakan Python prosedural, nama variabel deskriptif, fungsi pendek dengan satu tanggung jawab, dan komentar bahasa Indonesia untuk keputusan yang tidak jelas dari kode.

Sebelum mengedit, baca README, project.yaml, panduan, pembagian tugas, seluruh src, notebook, skema SQL, dataset dan proposal/rubrik dosen jika tersedia. Buat branch `refactor/uas-simple` dari mainnan. Jangan mengubah branch asli, menghapus data mentah, atau mengubah hasil pengujian historis. Catat baseline dan rencana perubahan. Jika ketentuan asli dosen belum tersedia, minta dokumen tersebut sebelum menyatakan semua persyaratan terpenuhi.

## 2. Cerita project yang harus tetap utuh

Dengue adalah infeksi virus yang ditularkan nyamuk; DBD adalah salah satu bentuk klinis dengue yang dikenal masyarakat Indonesia. Dataset OpenDengue dapat mencakup definisi kasus yang berbeda, sehingga tidak semua angka boleh otomatis disebut kasus DBD terkonfirmasi. Data kasus bulanan dan cuaca per jam berasal dari sumber berbeda. ETL menyelaraskan kode provinsi dan bulan, meringkas cuaca, lalu menggabungkan hasil ke MySQL. RabbitMQ mendistribusikan pekerjaan kepada worker. Project bukan prediksi penyakit dan tidak membuktikan kausalitas cuaca terhadap dengue.

Pertahankan cakupan saat ini: lima provinsi, 24 bulan (2022–2023), 120 batch provinsi-bulan dan 240 job (dua job per batch). Gunakan snapshot CSV OpenDengue, CSV metadata dan JSON Open-Meteo yang sudah tersedia. Jangan mengklaim pengambilan API langsung. Cuaca adalah pengamatan pada titik referensi, bukan rerata seluruh provinsi.

## 3. Arsitektur minimum

```mermaid
flowchart TD
    S[Python scheduler] --> R[RabbitMQ topic exchange]
    R --> Q1[q.dengue]
    R --> Q2[q.weather]
    Q1 --> W[Worker yang sama: 1 atau 2 proses]
    Q2 --> W
    D[CSV dengue dan metadata] --> W
    C[JSON cuaca per jam] --> W
    W --> DB[MySQL staging]
    DB --> I[Integrator]
    I --> F[Fact dengue weather]
    F --> V[Notebook visualisasi]
```

Scheduler menerbitkan pesan pekerjaan, bukan mengirim seluruh dataset. Worker membaca file, melakukan transformasi dan menulis staging. Integrator menggabungkan staging setelah pekerjaan selesai. Pertahankan dua queue dan satu kode worker yang dapat melayani keduanya agar skenario benchmark tetap sebanding. Docker Compose saat ini hanya menjalankan RabbitMQ dan MySQL; Python berjalan pada host. Pertahankan desain ini jika dosen tidak mewajibkan containerisasi penuh.

## 4. Audit dan target per file

Jumlah baris fisik Python saat ini 953, termasuk komentar dan baris kosong. Target 271–401 baris dari diskusi sebelumnya hanyalah aspirasi, bukan kriteria kelulusan. Bila validasi atau keterbacaan membutuhkan lebih banyak baris, pertahankan.

| File | Saat ini | Rekomendasi |
|---|---:|---|
| config.py | 110 | Konstanta, mapping provinsi, path dan pembentukan job; hapus konfigurasi duplikat hanya setelah audit pemakaian. |
| db.py | 149 | Pertahankan koneksi, transaksi, schema, upsert, log dan query yang dipakai. Hindari helper generik yang tidak diperlukan. |
| parse_dengue.py | 157 | Filter Admin1/Month, mapping wilayah, normalisasi bulan, join metadata UUID, klasifikasi kata kunci. Jangan membuang provenance atau definisi kasus. |
| parse_weather.py | 80 | Baca JSON, validasi array, agregasi mean suhu/kelembapan dan sum hujan, kualitas data. Hapus wrapper hanya jika tidak digunakan. |
| scheduler.py | 120 | Satu fungsi koneksi/topologi, publish batch dan jadwal interval; pertahankan mode demo dan pengiriman seluruh batch. |
| worker.py | 107 | Satu fungsi process_job dan satu callback konsumsi; ACK setelah commit, NACK gagal, prefetch 1, log PID. Kurangi opsi CLI yang tidak diperlukan. |
| integrator.py | 89 | Satu alur join staging dan upsert fact; ekspor CSV di luar benchmark. |
| benchmark.py | 140 | Pertahankan tiga skenario, tiga pengulangan, timeout, cleanup, validasi kesetaraan output dan CSV. Sederhanakan orchestration tanpa menghilangkan kontrol eksperimen. |
| __init__.py | 1 | Pertahankan. |

Jangan menggabungkan semua modul menjadi satu file. Jangan menggunakan class, decorator custom, metaprogramming, async, framework tambahan atau one-liner rumit jika fungsi biasa cukup. Type hints sederhana boleh dipertahankan jika membantu pemahaman. Jangan menghapus cache pembacaan CSV tanpa menguji dampak benchmark; jelaskan cache sebagai penyimpanan hasil pembacaan dalam memori proses.

## 5. Fungsi wajib dan batas penyederhanaan

| Kebutuhan | Bukti minimum |
|---|---|
| Real-world | Dua sumber historis dengan asal data dan definisi kasus terdokumentasi |
| Scheduling | APScheduler benar-benar memicu publish berkala |
| RabbitMQ | Exchange etl.jobs, q.dengue, q.weather, routing key sesuai |
| Distribusi | Dua proses worker yang sama menerima job; tampilkan PID pada log |
| Extract | Worker membaca CSV dan JSON mentah |
| Transform | Standardisasi kode wilayah/bulan, agregasi cuaca, pengolahan teks metadata berbasis aturan |
| Entity matching | Join berdasarkan province_code dan month |
| Load | MySQL staging dan fact, primary key gabungan, upsert |
| Visualisasi | Notebook dengan grafik kasus, cuaca, dan benchmark; konfirmasi apakah notebook memenuhi definisi dashboard dosen |
| Benchmark | A langsung tanpa broker, B satu worker, C dua worker, beban dan hasil setara |
| Multimodality | Data tabular, deret waktu dan teks metadata; konfirmasi definisi dosen, jangan mengklaim CSV/JSON saja cukup |

Jangan menghapus fitur wajib hanya karena sulit dipahami. Ajarkan fitur tersebut dengan contoh kecil. Jangan menambah login, REST API, React, Redis, Kubernetes, ML, NLP model besar, retry framework atau dashboard kompleks. Pertahankan validasi input, transaksi, penanganan error dan idempotensi dasar.

## 6. Perbaikan konkret sebelum UAS

1. Audit dependensi: `python-dotenv` dan `psutil` digunakan tetapi belum ada di requirements. Tambahkan bila masih digunakan; pin versi mayor APScheduler yang kompatibel dengan API saat ini. Uji instalasi bersih.
2. `benchmark.py`: saat ini skenario C mengekspor CSV dalam waktu terukur, A/B tidak. Gunakan `export_csv=False` untuk semua skenario dan ekspor setelah pengukuran. Jelaskan batas timer dan perlakuan startup/cache. Tunggu seluruh job sukses dan tidak ada pekerjaan tersisa, bukan hanya jumlah staging; jangan menghentikan worker sebelum ACK selesai. Hentikan worker/scheduler eksternal sebelum benchmark; reset/purge hanya database dan queue khusus pengujian.
3. Bandingkan hasil fact yang diurutkan berdasarkan kunci, seluruh kolom bisnis termasuk kelembapan dan status kualitas; abaikan timestamp teknis. Checksum lama hanya memeriksa beberapa agregat, sehingga belum membuktikan kesetaraan seluruh isi.
4. Sinkronkan README, notebook dan grafik dengan benchmark.csv hasil pengujian ulang. Jangan mengarang angka atau menjanjikan dua worker selalu lebih cepat.
5. `parse_dengue.py` saat ini memilih `matches.iloc[0]`. Audit apakah ada lebih dari satu record per provinsi-bulan. Jika ada, dokumentasikan aturan pemilihan sumber/definisi kasus yang dapat dipertanggungjawabkan; jangan menjumlahkan sumber tumpang tindih.
6. Pertahankan validasi panjang array cuaca, jam valid dan missing value. Jangan mengubah data hilang menjadi nol. Periksa satuan dan titik koordinat dari metadata.
7. Pindahkan decoding JSON worker ke dalam penanganan error agar pesan rusak tidak mematikan consumer. ACK hanya setelah penulisan berhasil; NACK tanpa requeue untuk error permanen dan catat kegagalan. Jangan mengklaim retry otomatis jika tidak ada.
8. Integrator saat ini manual. Pertahankan sebagai langkah demo eksplisit jika diizinkan; bila dosen mewajibkan otomatisasi end-to-end, tambahkan satu fungsi orkestrasi sederhana yang menunggu seluruh job berhasil lalu memanggil integrator, dengan timeout. Hindari service tambahan.
9. Gabungkan panduan instalasi ke README, pertahankan pembagian tugas. Notebook audit boleh tetap disimpan; kurangi notebook aktif menjadi audit data dan visualisasi/benchmark bila tidak bertentangan dengan proposal. Jangan menghapus bukti pekerjaan anggota.
10. Gunakan kredensial demo lokal saja; jangan expose port MySQL/RabbitMQ ke internet atau commit password asli.

## 7. Gaya coding yang diharapkan

Contoh ilustrasi transformasi (bukan pengganti langsung parser yang sekarang):

```python
import pandas as pd

# Data cuaca sudah disusun menjadi tabel per jam.
def ringkas_cuaca(df):
    df = df.copy()
    df['bulan'] = pd.to_datetime(df['time']).dt.strftime('%Y-%m')
    return df.groupby('bulan').agg(
        suhu_rata_rata=('temperature_2m', 'mean'),
        kelembapan_rata_rata=('relative_humidity_2m', 'mean'),
        total_hujan=('precipitation', 'sum'),
    ).reset_index()
```

Kode aktual tetap harus mempertahankan validasi, kunci wilayah dan penanganan data hilang. Jangan menyalin contoh ini tanpa menyesuaikan struktur JSON asli.

## 8. Tahapan pelaksanaan dan acceptance test

- [ ] Tahap 0: baca rubrik asli; buat matriks persyaratan ke file/fungsi. Catat bagian yang belum pasti.
- [ ] Tahap 1: jalankan baseline dari branch asli; simpan hasil dan error apa adanya.
- [ ] Tahap 2: perbaiki dependensi dan sederhanakan konfigurasi/parser. Uji satu batch Jawa Timur Januari 2023 terhadap baseline yang valid.
- [ ] Tahap 3: sederhanakan scheduler/worker/database/integrator. Uji satu batch menghasilkan dua job dan satu fact; ulangi batch dan pastikan tidak ada duplikasi.
- [ ] Tahap 4: uji pesan rusak, file tidak ditemukan, data cuaca hilang, dan penghentian worker. Pastikan kegagalan terlihat dan tidak dilaporkan sukses.
- [ ] Tahap 5: jalankan seluruh 120 batch, verifikasi 240 job sukses dan 120 kunci fact unik bila data lengkap. Jika tidak, laporkan penyebab dan jangan memalsukan hasil.
- [ ] Tahap 6: jalankan benchmark A/B/C masing-masing tiga kali pada mesin dan dataset yang sama. Catat median, rentang, speedup B/C, dan kesetaraan output. A/B/C harus menjalankan transformasi dan load yang sama.
- [ ] Tahap 7: perbarui README, visualisasi, dan panduan bedah kode. Uji instalasi dari clone baru.

Perintah yang sudah ada sebagai titik awal: `docker compose up -d`, `python -m src.worker` (dua terminal untuk dua worker), `python -m src.scheduler`, `python -m src.integrator`, `python -m src.benchmark --runs 3`. Verifikasi argumen aktual dari CLI sebelum menulis panduan; dokumentasikan perintah final untuk satu batch dan seluruh batch. Jangan mengklaim pengujian berhasil jika belum benar-benar dijalankan.

## 9. Pembagian kerja dan belajar

| Anggota | Tanggung jawab | Harus mampu menjelaskan |
|---|---|---|
| 1 | Data dan parser | CSV/JSON, UUID metadata, filter, normalisasi, mean/sum, missing value |
| 2 | Scheduler dan worker | Producer, exchange, routing key, queue, consumer, ACK/NACK, prefetch, dua proses |
| 3 | Database, integrasi dan benchmark | Staging, primary key, upsert, join, timer, median, speedup, kesetaraan output |

Semua anggota harus bisa menjelaskan alur end-to-end. Untuk setiap file Python buat panduan: tujuan file, input/output, fungsi, urutan eksekusi, penjelasan setiap blok/baris yang penting, alasan library, konsekuensi jika dihapus, dan satu latihan perubahan kecil. Gunakan contoh data Jawa Timur Januari 2023 yang benar-benar berasal dari dataset atau beri label ilustrasi.

## 10. Simulasi bedah kode

| Pertanyaan dosen | Jawaban inti yang harus dipahami |
|---|---|
| Kenapa RabbitMQ? | Memisahkan penerbit job dari pelaksana; beberapa worker dapat mengambil pekerjaan. |
| Kenapa dua queue? | Memisahkan jenis pekerjaan dengue dan cuaca, bukan berarti harus dua kode worker. |
| Apa isi pesan? | Identitas job, jenis task, wilayah, bulan, path file; bukan seluruh dataset. |
| Apa fungsi ACK? | Memberi tahu broker bahwa pesan selesai setelah data berhasil ditulis. |
| Jika worker mati sebelum ACK? | Pesan belum diakui dapat dikirim ulang setelah koneksi putus; upsert mencegah baris ganda. |
| Apa fungsi prefetch 1? | Membatasi pesan belum diakui per consumer sesuai pengaturan broker; membantu pembagian kerja. |
| Kenapa suhu mean dan hujan sum? | Suhu diringkas sebagai rata-rata, presipitasi sebagai akumulasi periode. |
| Kenapa join provinsi dan bulan? | Menyamakan unit observasi kedua sumber. |
| Apa bukti distribusi? | Log PID berbeda dan job yang diproses, bukan sekadar dua terminal terbuka. |
| Kenapa benchmark tiga skenario? | Memisahkan overhead broker dan manfaat penambahan worker. |
| Apakah ini prediksi DBD? | Tidak, ini integrasi dan visualisasi data historis. |

Latihan langsung: ubah interval scheduler; ubah jumlah worker dari satu menjadi dua; telusuri satu job dari pesan sampai fact; jalankan ulang batch; jelaskan satu query join. Jangan menghafal jawaban tanpa melihat kode aktual.

## 11. Deliverable wajib dari coding agent

1. Branch refactor yang dapat dijalankan dan tidak merusak branch asli.
2. `REFACTOR_REPORT.md`: daftar file/fungsi sebelum-sesudah, alasan perubahan, jumlah baris aktual, persyaratan yang tetap terpenuhi, risiko dan keterbatasan.
3. README ringkas dengan perintah yang telah diuji dan diagram sesuai implementasi.
4. `PANDUAN_BEDAH_KODE.md`: panduan per file dan latihan tanya jawab.
5. Bukti pengujian aktual dan benchmark.csv yang konsisten dengan grafik.
6. Daftar persyaratan yang masih perlu konfirmasi dosen, terutama multimodality, dashboard, otomatisasi integrator, dan containerisasi.

## 12. Definition of done

Project selesai jika semua ketentuan asli dosen terpetakan, pipeline berhasil dijalankan dari lingkungan bersih, output benar dan dapat direproduksi, benchmark adil, dokumentasi sesuai kode, dan setiap anggota mampu menjelaskan bagian tugasnya tanpa bergantung pada AI. Berhenti menambah fitur setelah kondisi tersebut tercapai.

**Batas audit dokumen ini:** berdasarkan pemeriksaan statis ZIP project sendiri, README, project.yaml dan modul Python. Dokumen rubrik asli dosen tidak diperiksa ulang dalam penyusunan ini. Belum ada perubahan kode atau pengujian runtime. Target penyederhanaan dan pilihan mempertahankan struktur modul adalah rekomendasi, bukan hasil refactoring yang telah selesai.
