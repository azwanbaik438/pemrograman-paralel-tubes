# Distributed Service Availability Scanner

Tugas Proyek Pemrograman Paralel: aplikasi Python yang memeriksa ketersediaan layanan (host dan port) secara terdistribusi.
Satu coordinator membagi target ke beberapa worker lewat TCP socket (pesan JSON), dan tiap worker memeriksa target dengan process pool (multiprocessing).

## Struktur

| File | Fungsi |
| --- | --- |
| `coordinator.py` | Membaca dan memvalidasi target, membagi ke worker, mengumpulkan hasil, failover, laporan, mode sequential/parallel/compare, mengirim `STOP` |
| `worker.py` | Menerima target, memeriksa (sequential atau process pool), mengirim hasil, berhenti saat `STOP` |
| `common.py` | Fungsi pemeriksaan (`check_service`), mode sequential dan parallel, kirim/baca pesan JSON |
| `benchmark.py` | Benchmark pada satu worker: sequential vs parallel p = 2, 4, lengkap dengan speedup dan efficiency |
| `targets.example.json` | Contoh daftar target. Salin menjadi `targets.json` lalu sesuaikan |

Python 3.8+ tanpa library tambahan.

## Menjalankan

1. Salin `targets.example.json` menjadi `targets.json`, isi dengan target yang diizinkan (localhost, jaringan lab, atau milik sendiri).
2. (Opsional) Buat layanan uji agar ada yang `OPEN`, masing-masing di terminal sendiri:

```
python -m http.server 8000
python -m http.server 8001
```

3. Jalankan dua worker, masing-masing di terminal sendiri:

```
python worker.py --port 5001 --name Worker-1
python worker.py --port 5002 --name Worker-2
```

4. Jalankan coordinator:

```
python coordinator.py --mode parallel --processes 2
python coordinator.py --mode sequential
python coordinator.py --mode compare --processes 4
```

`--mode compare` menjalankan sequential lalu parallel dengan target yang sama, lalu mencetak Ts, Tp, speedup, efficiency, dan pengecekan konsistensi hasil.

Opsi coordinator:

| Opsi | Arti |
| --- | --- |
| `--workers IP:PORT,IP:PORT` | Daftar worker (bawaan: `127.0.0.1:5001,127.0.0.1:5002`) |
| `--targets FILE` | File target (bawaan: `targets.json`) |
| `--mode` | `sequential`, `parallel` (bawaan), atau `compare` |
| `--processes N` | Jumlah proses per worker pada mode parallel, minimal 2 (bawaan: 2) |
| `--timeout DETIK` | Batas waktu per target (bawaan: 2) |
| `--save FILE.csv` | Simpan hasil ke CSV |
| `--no-stop` | Jangan kirim `STOP` di akhir |

Di akhir, coordinator mengirim `STOP` sehingga kedua worker menutup process pool dan socket lalu berhenti. Untuk menjalankan di beberapa laptop, jalankan worker di laptop lain dan isi `--workers` dengan IP laptop tersebut (izinkan port worker di firewall).

## Benchmark (satu worker)

```
python benchmark.py
python benchmark.py --repeat 5 --processes 2,4
python benchmark.py --targets targets.json
```

`benchmark.py` menjalankan satu worker lokal sendiri, memakai beban kerja yang sama untuk semua konfigurasi, mengulang tiap konfigurasi (bawaan 5 kali, ditambah satu pemanasan yang tidak dihitung), lalu menyimpan `benchmark_results.csv` dan `benchmark_summary.md`.

Beban bawaan berisi 200 target localhost (OPEN dan CLOSED) dengan jeda buatan `delay_ms` 20 ms per target untuk mensimulasikan latensi jaringan, karena pemeriksaan localhost murni selesai dalam hitungan milidetik sehingga overhead membuat proses lebih besar daripada pekerjaannya. Untuk beban nyata, pakai `--targets`.

## Format pesan

Satu pesan = satu objek JSON per baris (TCP socket).

```json
{"command": "CHECK_SERVICE", "id": 0, "host": "127.0.0.1", "port": 8000, "timeout": 2}
{"command": "RUN", "mode": "parallel", "processes": 2}
{"id": 0, "host": "127.0.0.1", "port": 8000, "status": "OPEN", "response_time_ms": 2.3, "pid": 1234, "timestamp": "2026-12-22T19:08:38", "worker": "Worker-1"}
{"command": "DONE", "worker": "Worker-1", "mode": "parallel", "count": 4, "processes": 2, "elapsed_s": 0.045}
{"command": "STOP"}
```

Status: `OPEN`, `CLOSED`, `TIMEOUT`, `ERROR`. Pesan yang tidak valid dibalas `{"error": "..."}` tanpa menghentikan worker.

## Penanganan kesalahan

- Target tidak valid di file target dilewati dengan peringatan.
- Pesan bukan JSON, command tidak dikenal, atau field salah ditolak oleh worker, dan worker tetap berjalan.
- Worker yang gagal atau tidak terjangkau: target miliknya dikirim ulang (satu kali) ke worker yang masih hidup (failover).
- Timeout per target menghasilkan status `TIMEOUT`, bukan error program.
- Process pool ditutup dan di-join setelah setiap pekerjaan, socket ditutup lewat `with`, dan `Ctrl+C` pada worker menutup socket dengan rapi.

## Batasan penggunaan

Pemindaian hanya boleh pada localhost, jaringan laboratorium, atau target yang telah mendapat izin.

## Anggota kelompok

- Nazwa Sulistiyawati
- Anggun Ramadhani
- Lira Aurora Verina