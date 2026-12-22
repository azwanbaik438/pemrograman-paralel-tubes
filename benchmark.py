"""Benchmark kinerja pada SATU worker: sequential (p=1) vs parallel (p=2, 4, ...).

Skrip ini mandiri: ia menjalankan satu worker lokal, membuat beban kerja yang sama
untuk semua konfigurasi, mengulang tiap konfigurasi beberapa kali, lalu mencetak
tabel Mode | Worker | Proses | Waktu | Speedup | Efficiency, dan menyimpan
benchmark_results.csv (semua pengulangan) serta benchmark_summary.md (tabel akhir).

Contoh:
  python benchmark.py                          # beban bawaan: 200 target, jeda 20 ms
  python benchmark.py --repeat 5 --processes 2,4
  python benchmark.py --targets targets.json   # pakai daftar target sendiri
"""
import argparse
import csv
import os
import platform
import socket
import statistics
import subprocess
import sys
import threading
import time

from coordinator import consistent, load_targets, run_distributed, stop_workers

HERE = os.path.dirname(os.path.abspath(__file__))


def start_listeners(n):
    """Buka n port lokal yang menerima koneksi (target berstatus OPEN)."""
    socks = []
    for _ in range(n):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.bind(("127.0.0.1", 0))
        s.listen(128)
        socks.append(s)

        def loop(sock=s):
            while True:
                try:
                    c, _ = sock.accept()
                    c.close()
                except OSError:
                    return
        threading.Thread(target=loop, daemon=True).start()
    return socks


def make_workload(count, delay_ms, timeout, open_ports):
    """Target OPEN di localhost, dengan jeda buatan (latensi)."""
    ports = open_ports  # port CLOSED di localhost Windows butuh ~2 detik per cek, jadi tidak dipakai di beban benchmark
    return [{"command": "CHECK_SERVICE", "id": i, "host": "127.0.0.1",
             "port": ports[i % len(ports)], "timeout": timeout, "delay_ms": delay_ms}
            for i in range(count)]


def wait_port(port, tries=50):
    for _ in range(tries):
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.5).close()
            return True
        except OSError:
            time.sleep(0.2)
    return False


def measure(addr, tasks, ps, repeat):
    """Jalankan semua konfigurasi. Return (baris_mentah, ringkasan, konsisten)."""
    run_distributed([addr], tasks, "parallel", 2)              # pemanasan, tidak dihitung
    raw, summary, base, all_ok = [], [], None, True
    for mode, p in [("sequential", 1)] + [("parallel", p) for p in ps]:
        times = []
        for k in range(repeat):
            run = run_distributed([addr], tasks, mode, max(p, 2))
            if run["pending"]:
                sys.exit(f"Ada target yang tidak selesai pada {mode} p={p}")
            if base is None:
                base = run["results"]
            beda = consistent(base, run["results"])
            all_ok &= not beda
            times.append(run["elapsed"])
            raw.append({"mode": mode, "p": p, "ulangan": k + 1,
                        "waktu_s": round(run["elapsed"], 4), "konsisten": not beda})
            print(f"  {mode:<10} p={p}  ulangan {k + 1}: {run['elapsed']:.3f} s")
        summary.append({"mode": mode, "p": p, "mean": statistics.mean(times),
                        "std": statistics.stdev(times) if len(times) > 1 else 0.0})
    return raw, summary, all_ok


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--repeat", type=int, default=5, help="pengulangan tiap konfigurasi")
    ap.add_argument("--processes", default="2,4", help="nilai p untuk mode parallel")
    ap.add_argument("--count", type=int, default=200, help="jumlah target beban bawaan")
    ap.add_argument("--delay-ms", type=float, default=20.0,
                    help="jeda buatan per target (simulasi latensi jaringan)")
    ap.add_argument("--timeout", type=float, default=2.0)
    ap.add_argument("--targets", default=None, help="pakai file target sendiri")
    ap.add_argument("--port", type=int, default=5101, help="port worker uji")
    args = ap.parse_args()
    ps = sorted({int(x) for x in args.processes.split(",") if int(x) >= 2})

    listeners = start_listeners(3)
    if args.targets:
        tasks = load_targets(args.targets, args.timeout)
        beban = f"file {args.targets} ({len(tasks)} target)"
    else:
        tasks = make_workload(args.count, args.delay_ms, args.timeout,
                              [s.getsockname()[1] for s in listeners])
        beban = f"bawaan ({args.count} target, jeda buatan {args.delay_ms:g} ms per target)"

    addr = f"127.0.0.1:{args.port}"
    proc = subprocess.Popen([sys.executable, os.path.join(HERE, "worker.py"),
                             "--port", str(args.port), "--name", "Worker-Bench"],
                            cwd=HERE, stdout=subprocess.DEVNULL)
    try:
        if not wait_port(args.port):
            sys.exit("Worker uji tidak dapat dijalankan.")
        info = (f"{platform.processor() or platform.machine()}, {os.cpu_count()} logical "
                f"processor, {platform.system()} {platform.release()}")
        print(f"Beban kerja : {beban}")
        print(f"Perangkat   : {info}")
        print(f"Pengulangan : {args.repeat}x per konfigurasi (+1 pemanasan, tidak dihitung)\n")
        raw, summary, ok = measure(addr, tasks, ps, args.repeat)
    finally:
        stop_workers([addr])
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        for s in listeners:
            s.close()

    ts = summary[0]["mean"]
    lines = ["| Mode | Worker | Proses | Waktu rata-rata (s) | Std dev (s) | Speedup | Efficiency |",
             "| --- | --- | --- | --- | --- | --- | --- |"]
    for s in summary:
        speed = ts / s["mean"]
        eff = speed / s["p"] * 100
        lines.append(f"| {s['mode'].capitalize()} | 1 | {s['p']} | {s['mean']:.3f} | "
                     f"{s['std']:.3f} | {speed:.2f} | {eff:.1f}% |")
    table = "\n".join(lines)
    print("\n" + table)
    print("\nKonsistensi hasil sequential vs parallel: " +
          ("SAMA pada semua pengulangan" if ok else "ADA PERBEDAAN (periksa log)"))

    with open(os.path.join(HERE, "benchmark_results.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["mode", "p", "ulangan", "waktu_s", "konsisten"])
        w.writeheader()
        w.writerows(raw)
    with open(os.path.join(HERE, "benchmark_summary.md"), "w", encoding="utf-8") as f:
        f.write(f"Beban kerja: {beban}\n\nPerangkat: {info}\n\n"
                f"Pengulangan: {args.repeat}x per konfigurasi\n\n{table}\n")
    print("Tersimpan: benchmark_results.csv dan benchmark_summary.md")


if __name__ == "__main__":
    main()