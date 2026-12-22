"""Coordinator: membaca target, membaginya ke worker, mengumpulkan hasil,
mencetak laporan, lalu mengirim STOP.

Contoh:
  python coordinator.py --mode parallel --processes 2
  python coordinator.py --mode sequential
  python coordinator.py --mode compare --processes 4     # bandingkan kedua mode
"""
import argparse
import csv
import json
import socket
import sys
import threading
import time
from collections import Counter

from common import read_json, send_json


# ---------------------------------------------------------------- target
def load_targets(path, timeout):
    """Baca dan validasi daftar target. Target tidak valid dilewati dengan peringatan."""
    with open(path, encoding="utf-8") as f:
        raw = json.load(f)
    if not isinstance(raw, list):
        raise ValueError("isi file harus berupa daftar (list) target")
    tasks = []
    for i, item in enumerate(raw):
        try:
            extra = {}
            if isinstance(item, dict):
                host, port = item["host"], int(item["port"])
                if "delay_ms" in item:
                    extra["delay_ms"] = float(item["delay_ms"])
            else:
                host, port = item[0], int(item[1])
            if not isinstance(host, str) or not host or not 1 <= port <= 65535:
                raise ValueError
        except (KeyError, IndexError, TypeError, ValueError):
            print(f"[peringatan] target #{i} tidak valid, dilewati: {item}")
            continue
        task = {"command": "CHECK_SERVICE", "id": len(tasks),
                "host": host, "port": port, "timeout": timeout}
        task.update(extra)
        tasks.append(task)
    return tasks


# ---------------------------------------------------------------- jaringan
def _talk_to_worker(addr, tasks, mode, processes, results, summaries, lock):
    """Kirim satu paket pekerjaan ke satu worker. Return True jika berhasil penuh."""
    host, port = addr.rsplit(":", 1)
    io_timeout = 30 + len(tasks) * max(float(t.get("timeout", 2)) for t in tasks)
    try:
        with socket.create_connection((host, int(port)), timeout=10) as conn:
            conn.settimeout(io_timeout)
            rfile = conn.makefile("r", encoding="utf-8", newline="\n")
            wfile = conn.makefile("w", encoding="utf-8", newline="\n")
            with rfile, wfile:
                for t in tasks:
                    send_json(wfile, t)
                send_json(wfile, {"command": "RUN", "mode": mode, "processes": processes})
                got, done = [], None
                while True:
                    msg = read_json(rfile)
                    if msg is None:
                        raise ConnectionError("koneksi terputus sebelum DONE")
                    if msg.get("command") == "DONE":
                        done = msg
                        break
                    if "error" in msg:
                        print(f"[peringatan] {addr}: {msg['error']}")
                        continue
                    got.append(msg)
                if done.get("error"):
                    raise RuntimeError(done["error"])
        with lock:                       # hasil dipakai hanya jika paket selesai penuh
            results.extend(got)
            summaries.append(dict(done, addr=addr))
        return True
    except (OSError, ValueError, RuntimeError) as e:
        print(f"[error] worker {addr}: {e}")
        return False


def run_distributed(workers, tasks, mode="parallel", processes=2):
    """Bagi target ke worker, kumpulkan hasil. Jika ada worker gagal, target yang belum
    selesai dikirim ulang (sekali) ke worker yang masih hidup.
    Return dict: results, summaries, elapsed, failed, pending."""
    t0 = time.perf_counter()
    results, summaries, lock = [], [], threading.Lock()
    pending, alive, failed = list(tasks), list(workers), []

    for _ in range(2):                   # percobaan awal + satu kali failover
        if not pending or not alive:
            break
        chunks = [pending[i::len(alive)] for i in range(len(alive))]
        outcome, threads = {}, []

        def job(addr, chunk):
            outcome[addr] = _talk_to_worker(addr, chunk, mode, processes,
                                            results, summaries, lock)

        for addr, chunk in zip(alive, chunks):
            if chunk:
                th = threading.Thread(target=job, args=(addr, chunk))
                th.start()
                threads.append(th)
        for th in threads:
            th.join()

        failed += [a for a in alive if outcome.get(a) is False]
        alive = [a for a in alive if outcome.get(a) is not False]
        done_ids = {r["id"] for r in results}
        pending = [t for t in tasks if t["id"] not in done_ids]
        if pending and alive and failed:
            print(f"[failover] {len(pending)} target dikirim ulang ke worker yang hidup")

    return {"results": results, "summaries": summaries,
            "elapsed": time.perf_counter() - t0, "failed": failed, "pending": pending}


def stop_workers(workers):
    """Kirim STOP ke setiap worker. Kesalahan koneksi hanya dicatat."""
    for addr in workers:
        host, port = addr.rsplit(":", 1)
        try:
            with socket.create_connection((host, int(port)), timeout=5) as conn:
                wfile = conn.makefile("w", encoding="utf-8", newline="\n")
                with wfile:
                    send_json(wfile, {"command": "STOP"})
        except OSError as e:
            print(f"[peringatan] STOP ke {addr} gagal: {e}")


# ---------------------------------------------------------------- laporan
def status_by_id(results):
    return {r["id"]: r["status"] for r in results}


def consistent(res_a, res_b):
    """Hasil dua mode konsisten jika status tiap target sama. Return daftar id berbeda."""
    a, b = status_by_id(res_a), status_by_id(res_b)
    return sorted(i for i in set(a) | set(b) if a.get(i) != b.get(i))


def print_report(run, total, label):
    results = sorted(run["results"], key=lambda r: r["id"])
    print()
    print(f"{'Host:Port':<28}{'Status':<9}{'Waktu(ms)':>10}  {'Worker':<10}{'PID':>7}  Timestamp")
    print("-" * 86)
    for r in results:
        hp = f"{r['host']}:{r['port']}"
        print(f"{hp:<28}{r['status']:<9}{r['response_time_ms']:>10}  "
              f"{r.get('worker', '-'):<10}{r['pid']:>7}  {r['timestamp']}")
        if r.get("detail"):
            print(f"    -> {r['detail']}")
    c = Counter(r["status"] for r in results)
    print("-" * 86)
    print(f"Mode      : {label}")
    print(f"Ringkasan : OPEN={c['OPEN']} CLOSED={c['CLOSED']} "
          f"TIMEOUT={c['TIMEOUT']} ERROR={c['ERROR']}  ({len(results)}/{total} target selesai)")
    for s in sorted(run["summaries"], key=lambda s: s["addr"]):
        print(f"  {s['worker']} ({s['addr']}): {s['count']} target, "
              f"{s['processes']} proses, {s['elapsed_s']} s")
    if run["failed"]:
        print(f"  Worker gagal: {', '.join(run['failed'])}")
    if run["pending"]:
        print(f"  PERINGATAN: {len(run['pending'])} target tidak terselesaikan")
    print(f"Waktu total: {run['elapsed']:.3f} s")


def save_csv(path, run):
    cols = ["id", "host", "port", "status", "response_time_ms", "worker", "pid", "timestamp"]
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
        w.writeheader()
        for r in sorted(run["results"], key=lambda r: r["id"]):
            w.writerow(r)
    print(f"Hasil disimpan ke {path}")


# ---------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", default="127.0.0.1:5001,127.0.0.1:5002",
                    help="daftar host:port worker, pisahkan dengan koma")
    ap.add_argument("--targets", default="targets.json")
    ap.add_argument("--mode", choices=["sequential", "parallel", "compare"], default="parallel")
    ap.add_argument("--processes", type=int, default=2, help="jumlah proses per worker (p >= 2)")
    ap.add_argument("--timeout", type=float, default=2.0, help="timeout per target (detik)")
    ap.add_argument("--save", default=None, help="simpan hasil ke file CSV")
    ap.add_argument("--no-stop", action="store_true", help="jangan kirim STOP di akhir")
    args = ap.parse_args()
    if args.processes < 2:
        sys.exit("--processes minimal 2 (syarat: setiap worker memakai minimal dua proses)")

    try:
        tasks = load_targets(args.targets, args.timeout)
    except (OSError, ValueError) as e:
        sys.exit(f"Gagal membaca {args.targets}: {e}")
    if not tasks:
        sys.exit("Tidak ada target valid.")
    workers = [w.strip() for w in args.workers.split(",") if w.strip()]
    if len(workers) < 2:
        print("[peringatan] syarat tugas: minimal dua worker")

    exit_code = 0
    try:
        if args.mode in ("sequential", "compare"):
            seq = run_distributed(workers, tasks, "sequential")
            print_report(seq, len(tasks), f"sequential ({len(workers)} worker, tanpa process pool)")
            exit_code |= bool(seq["pending"])
        if args.mode in ("parallel", "compare"):
            par = run_distributed(workers, tasks, "parallel", args.processes)
            print_report(par, len(tasks), f"parallel ({len(workers)} worker x p={args.processes})")
            exit_code |= bool(par["pending"])
        if args.mode == "compare":
            beda = consistent(seq["results"], par["results"])
            ts, tp = seq["elapsed"], par["elapsed"]
            speedup = ts / tp if tp else float("inf")
            print()
            print("=== Perbandingan sequential vs parallel ===")
            print(f"Ts (sequential)          : {ts:.3f} s")
            print(f"Tp (parallel, p={args.processes})       : {tp:.3f} s")
            print(f"Speedup = Ts/Tp          : {speedup:.2f}x")
            print(f"Efficiency = Speedup/p   : {speedup / args.processes * 100:.1f}%")
            print("Konsistensi hasil        : " +
                  ("SAMA (status semua target identik)" if not beda
                   else f"BERBEDA pada target id {beda}"))
            exit_code |= bool(beda)
        if args.save:
            save_csv(args.save, par if args.mode != "sequential" else seq)
    finally:
        if not args.no_stop:
            stop_workers(workers)
    sys.exit(1 if exit_code else 0)


if __name__ == "__main__":
    main()