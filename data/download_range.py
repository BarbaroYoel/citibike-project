#!/usr/bin/env python3
"""Descarga segmentada y reanudable de un ZIP de Citi Bike desde S3.

Divide el rango pendiente en N peticiones HTTP `Range` simultáneas y escribe
cada chunk en su offset con `os.pwrite`. Sin dependencias externas.

Un archivo `<output>.ranges` (JSON) registra qué rangos ya se completaron, así
que un corte no fuerza a redescargar lo que ya se bajó.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed

UA = {"User-Agent": "citibike-range-downloader/1.0"}


def remote_size(url: str, timeout: int) -> int:
    """Tamaño del objeto mediante una petición HEAD."""
    with urllib.request.urlopen(
        urllib.request.Request(url, method="HEAD", headers=UA), timeout=timeout
    ) as r:
        length = r.headers.get("Content-Length")
        if not length:
            raise RuntimeError("el servidor no devolvió Content-Length")
        return int(length)


def atomic_json(path: str, data: dict) -> None:
    """Escribe JSON de forma atómica para no perder el manifest si se corta."""
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(data, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def human(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.0f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--url", required=True)
    ap.add_argument("--output", required=True)
    ap.add_argument("--size", type=int, default=0,
                    help="tamaño esperado en bytes; 0 = consultar con HEAD")
    ap.add_argument("--connections", type=int, default=8)
    ap.add_argument("--retries", type=int, default=10)
    ap.add_argument("--timeout", type=int, default=60)
    args = ap.parse_args()

    url = args.url
    manifest_path = args.output + ".ranges"
    total = args.size or remote_size(url, args.timeout)

    # --- Plan de rangos: se reutiliza el plan guardado si existe. ---
    if os.path.exists(manifest_path):
        with open(manifest_path) as f:
            state = json.load(f)
        if state.get("total") != total:
            print(f"[warn] manifest distinto (esperaba {total}); se reinicia", file=sys.stderr)
            os.remove(manifest_path)
            if os.path.exists(args.output):
                os.remove(args.output)
            state = None
        elif not os.path.exists(args.output) or os.path.getsize(args.output) != total:
            print("[warn] el manifest no coincide con el archivo parcial; se reinicia", file=sys.stderr)
            os.remove(manifest_path)
            if os.path.exists(args.output):
                os.remove(args.output)
            state = None
        else:
            ranges = [tuple(x) for x in state["ranges"]]
            done = {tuple(x) for x in state["done"]}
            start = state["start"]
    else:
        state = None

    if state is None:
        start = os.path.getsize(args.output) if os.path.exists(args.output) else 0
        if start > total:
            print(f"[error] {args.output} pesa {start} > {total} bytes", file=sys.stderr)
            return 1
        n = max(1, min(args.connections, 32))
        chunk = max(1024 * 1024, (total - start + n - 1) // n)
        ranges = []
        s = start
        while s < total:
            e = min(s + chunk - 1, total - 1)
            ranges.append((s, e))
            s = e + 1
        done = set()
        atomic_json(manifest_path, {
            "total": total, "start": start, "ranges": ranges, "done": [],
        })

    pending = [r for r in ranges if r not in done]
    if not pending:
        print(f"[ok] {args.output} ya está completo ({total} bytes)")
        if os.path.exists(manifest_path):
            os.remove(manifest_path)
        return 0

    # El archivo se crea con el tamaño final; los huecos se rellenan por rangos.
    fd = os.open(args.output, os.O_RDWR | os.O_CREAT, 0o666)
    os.ftruncate(fd, total)

    n = max(1, min(args.connections, 32))
    base_done = start + sum(e - s + 1 for s, e in done)
    print(f"[download] {url}")
    print(f"[download] {human(base_done)}/{human(total)} ya descargados "
          f"({base_done * 100 / total:.1f}%); {len(pending)} rangos, {n} conexiones")

    lock = threading.Lock()
    transferred = 0
    t0 = time.time()
    last_print = 0.0
    failed: list[str] = []

    def worker(seg: tuple[int, int]) -> None:
        nonlocal transferred, last_print
        s, e = seg
        want = e - s + 1
        last: Exception | None = None
        for attempt in range(1, args.retries + 1):
            try:
                req = urllib.request.Request(
                    url, headers={**UA, "Range": f"bytes={s}-{e}"}
                )
                with urllib.request.urlopen(req, timeout=args.timeout) as r:
                    if r.status != 206:
                        raise RuntimeError(f"HTTP {r.status}, esperaba 206")
                    data = r.read(want + 1)
                if len(data) != want:
                    raise RuntimeError(f"respuesta de {len(data)} bytes, esperaba {want}")
                os.pwrite(fd, data, s)
                with lock:
                    done.add(seg)
                    transferred += want
                    atomic_json(manifest_path, {
                        "total": total, "start": start,
                        "ranges": ranges, "done": [list(x) for x in done],
                    })
                    now = time.time()
                    if now - last_print >= 1.0:
                        last_print = now
                        completed = base_done + transferred
                        pct = completed * 100 / total
                        spd = transferred / max(now - t0, 0.001)
                        eta = (total - completed) / max(spd, 1)
                        print(f"[progress] {human(completed)}/{human(total)} "
                              f"({pct:.1f}%) - {human(spd)}/s - ETA {eta:.0f}s",
                              flush=True)
                return
            except Exception as exc:  # noqa: BLE001 - se reintenta cualquier fallo
                last = exc
                if attempt < args.retries:
                    time.sleep(min(2 ** (attempt - 1), 20))
        raise RuntimeError(f"rango {s}-{e} falló tras {args.retries} intentos: {last}")

    try:
        with ThreadPoolExecutor(max_workers=n) as pool:
            futures = [pool.submit(worker, seg) for seg in pending]
            for fut in as_completed(futures):
                try:
                    fut.result()
                except Exception as exc:  # noqa: BLE001
                    failed.append(str(exc))
                    print(f"[error] {exc}", file=sys.stderr)
    finally:
        os.close(fd)

    if failed:
        print(f"[error] {len(failed)} rangos pendientes; repite el comando para reanudar",
              file=sys.stderr)
        return 1

    os.remove(manifest_path)
    print(f"[ok] {args.output} completo ({human(total)}) en {time.time() - t0:.0f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
