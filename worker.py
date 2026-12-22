"""Worker: menerima target dari coordinator, memeriksanya (sequential atau dengan
process pool), lalu mengirim hasilnya kembali.

Contoh: python worker.py --port 5001 --name Worker-1
"""
import argparse
import socket
import time

from common import read_json, run_parallel, run_sequential, send_json

MODES = ("sequential", "parallel")


def valid_task(msg):
    """Validasi pesan CHECK_SERVICE. Return None jika valid, atau teks alasan."""
    host = msg.get("host")
    if not isinstance(host, str) or not host:
        return "host harus teks tidak kosong"
    try:
        port = int(msg.get("port"))
    except (TypeError, ValueError):
        return "port harus angka"
    if not 1 <= port <= 65535:
        return "port harus 1-65535"
    return None


def handle_connection(conn, name):
    """Layani satu koneksi coordinator. Return True jika STOP diterima."""
    tasks = []
    rfile = conn.makefile("r", encoding="utf-8", newline="\n")
    wfile = conn.makefile("w", encoding="utf-8", newline="\n")
    with rfile, wfile:
        while True:
            try:
                msg = read_json(rfile)
            except ValueError:
                send_json(wfile, {"error": "pesan bukan JSON valid"})
                continue
            if msg is None:                      # koneksi ditutup tanpa STOP
                return False
            if not isinstance(msg, dict):
                send_json(wfile, {"error": "pesan harus berupa objek JSON"})
                continue

            cmd = msg.get("command")
            if cmd == "CHECK_SERVICE":
                alasan = valid_task(msg)
                if alasan:
                    send_json(wfile, {"error": f"CHECK_SERVICE ditolak: {alasan}"})
                else:
                    tasks.append(msg)
            elif cmd == "RUN":
                mode = msg.get("mode", "parallel")
                if mode not in MODES:
                    send_json(wfile, {"error": f"mode tidak dikenal: {mode}"})
                    continue
                try:
                    p = 1 if mode == "sequential" else max(2, int(msg.get("processes", 2)))
                except (TypeError, ValueError):
                    send_json(wfile, {"error": "processes harus angka"})
                    continue
                t0 = time.perf_counter()
                try:
                    results = run_sequential(tasks) if mode == "sequential" \
                        else run_parallel(tasks, p)
                except Exception as e:           # mis. gagal membuat proses
                    send_json(wfile, {"command": "DONE", "worker": name, "count": 0,
                                      "error": f"{type(e).__name__}: {e}"})
                    tasks = []
                    continue
                elapsed = time.perf_counter() - t0
                for r in results:
                    r["worker"] = name
                    send_json(wfile, r)
                send_json(wfile, {"command": "DONE", "worker": name, "mode": mode,
                                  "count": len(results), "processes": p,
                                  "elapsed_s": round(elapsed, 4)})
                print(f"[{name}] {len(results)} target selesai, mode={mode}, p={p}, "
                      f"{elapsed:.3f} s")
                tasks = []
            elif cmd == "STOP":
                return True
            else:
                send_json(wfile, {"error": f"command tidak dikenal: {cmd}"})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--name", default=None)
    args = ap.parse_args()
    name = args.name or f"Worker-{args.port}"

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as srv:
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((args.host, args.port))
        srv.listen(5)
        print(f"[{name}] menunggu pekerjaan di {args.host}:{args.port}")
        stop = False
        try:
            while not stop:
                conn, addr = srv.accept()
                print(f"[{name}] koneksi dari {addr[0]}:{addr[1]}")
                conn.settimeout(300)
                try:
                    with conn:
                        stop = handle_connection(conn, name)
                except OSError as e:
                    print(f"[{name}] koneksi bermasalah: {e}")
        except KeyboardInterrupt:
            print(f"\n[{name}] dihentikan lewat Ctrl+C")
    print(f"[{name}] socket ditutup, worker berhenti")


if __name__ == "__main__":
    main()