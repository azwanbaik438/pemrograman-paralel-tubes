"""Fungsi bersama untuk coordinator, worker, dan benchmark."""
import json
import os
import socket
import time
from datetime import datetime
from multiprocessing import Pool


def check_service(task):
    """Periksa satu pasangan host:port. Dijalankan oleh satu proses (atau oleh worker
    secara berurutan pada mode sequential).

    Field opsional `delay_ms` menambah jeda buatan sebelum koneksi untuk mensimulasikan
    latensi jaringan pada beban kerja benchmark. Jeda ikut dihitung di response time.
    """
    host = task["host"]
    port = int(task["port"])
    timeout = float(task.get("timeout", 2))
    delay_ms = float(task.get("delay_ms", 0) or 0)

    start = time.perf_counter()
    status, detail = "OPEN", None
    try:
        if delay_ms > 0:
            time.sleep(delay_ms / 1000.0)
        with socket.create_connection((host, port), timeout=timeout):
            pass
    except ConnectionRefusedError:
        status = "CLOSED"          # host terjangkau, port menolak koneksi
    except socket.timeout:
        status = "TIMEOUT"         # tidak ada respons sampai batas waktu
    except OSError as e:
        status = "ERROR"           # DNS gagal, jaringan tidak terjangkau, dll.
        detail = str(e)
    except Exception as e:         # kesalahan tak terduga tidak boleh mematikan proses
        status = "ERROR"
        detail = f"{type(e).__name__}: {e}"
    ms = round((time.perf_counter() - start) * 1000, 1)

    result = {
        "id": task.get("id"),
        "host": host,
        "port": port,
        "status": status,
        "response_time_ms": ms,
        "pid": os.getpid(),
        "timestamp": datetime.now().isoformat(timespec="seconds"),
    }
    if detail:
        result["detail"] = detail
    return result


def run_sequential(tasks):
    """Mode sequential: satu proses memeriksa semua target satu per satu."""
    return [check_service(t) for t in tasks]


def run_parallel(tasks, processes):
    """Mode parallel: process pool. Pool selalu ditutup dan di-join setelah selesai."""
    pool = Pool(processes=processes)
    try:
        return pool.map(check_service, tasks)
    finally:
        pool.close()
        pool.join()


def send_json(wfile, obj):
    """Kirim satu pesan JSON dalam satu baris."""
    wfile.write(json.dumps(obj) + "\n")
    wfile.flush()


def read_json(rfile):
    """Baca satu pesan JSON. None jika koneksi ditutup, ValueError jika bukan JSON valid."""
    line = rfile.readline()
    if not line:
        return None
    return json.loads(line)