import csv
import math
import os
import re
import statistics
import subprocess
import sys
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
FULL_LOG = BASE_DIR.parent / "Parallel_Log_Processing" / "data" / "HDFS.log"
BENCH_DATA = BASE_DIR / "bench_data"
BENCH_OUT = BASE_DIR / "bench_results"
SEQ_EXE = BASE_DIR / "prog1_seq.exe"
OMP_EXE = BASE_DIR / "prog1_omp.exe"

SIZES = [
    ("500MB", 500 * 1024 * 1024),
    ("1GB", 1024 * 1024 * 1024),
    ("FULL", None),
]
THREADS = [1, 2, 4, 6, 8, 12]
REPS = 5


def create_slice(src: Path, dst: Path, target_bytes: int) -> Path:
    if dst.exists() and dst.stat().st_size >= target_bytes:
        print(f"[SKIP] {dst.name} already exists ({dst.stat().st_size / (1024**2):.2f} MiB)")
        return dst
    print(f"[CREATE] {dst.name} (~{target_bytes / (1024**2):.0f} MiB)...")
    buf_size = 8 * 1024 * 1024
    written = 0
    with open(src, "rb") as fin, open(dst, "wb") as fout:
        while written < target_bytes:
            need = min(buf_size, target_bytes - written)
            chunk = fin.read(need)
            if not chunk:
                break
            fout.write(chunk)
            written += len(chunk)
        # Finish the current line cleanly at '\n'
        tail = fin.readline()
        if tail:
            fout.write(tail)
            written += len(tail)
    print(f"[DONE] {dst.name}: {written} bytes ({written / (1024**2):.2f} MiB)")
    return dst


def parse_output(text: str, is_omp: bool) -> dict:
    def get_float(pattern):
        m = re.search(pattern, text)
        return float(m.group(1)) if m else 0.0

    def get_int(pattern):
        m = re.search(pattern, text)
        return int(m.group(1)) if m else 0

    res = {
        "total_lines": get_int(r"Total lines scanned\s*:\s*(\d+)"),
        "distinct_blk": get_int(r"Distinct blk_ids\s*:\s*(\d+)"),
        "matched": get_int(r"Matched \(blk, event\) pairs\s*:\s*(\d+)"),
        "unknown": get_int(r"Unknown event lines\s*:\s*(\d+)"),
        "no_blk": get_int(r"Lines without blk_id\s*:\s*(\d+)"),
        "multi_raw": get_int(r"Lines w/ >=2 raw blk_\s*:\s*(\d+)"),
        "multi_dist": get_int(r"Lines w/ >=2 distinct blk_\s*:\s*(\d+)"),
        "t_init": get_float(r"T_init\s*:\s*([0-9.]+)\s*s"),
        "t_write": get_float(r"T_write\s*:\s*([0-9.]+)\s*s"),
        "t_total": get_float(r"T_total\s*:\s*([0-9.]+)\s*s"),
    }
    if is_omp:
        res["t_io"] = get_float(r"max thread IO=([0-9.]+)\s*s")
        res["t_compute"] = get_float(r"max thread compute=([0-9.]+)\s*s")
        res["t_parallel"] = get_float(r"T_parallel\s*:\s*([0-9.]+)\s*s")
        res["t_merge"] = get_float(r"T_merge\s*:\s*([0-9.]+)\s*s")
        res["t_rollup"] = get_float(r"T_rollup_topk\s*:\s*([0-9.]+)\s*s")
        res["t_core"] = res["t_parallel"] + res["t_merge"] + res["t_rollup"]
    else:
        res["t_io"] = get_float(r"T_io\s*:\s*([0-9.]+)\s*s")
        res["t_compute"] = get_float(r"T_compute\s*:\s*([0-9.]+)\s*s")
        res["t_parallel"] = 0.0
        res["t_merge"] = 0.0
        res["t_rollup"] = 0.0
        res["t_core"] = res["t_io"] + res["t_compute"]
    return res


def stats_of(vals):
    s = sorted(vals)
    n = len(s)
    med = statistics.median(s)
    mn = s[0]
    mx = s[-1]
    sd = statistics.stdev(s) if n > 1 else 0.0
    q1 = s[n // 4]
    q3 = s[(3 * n) // 4]
    return med, mn, mx, sd, q3 - q1


def main():
    BENCH_DATA.mkdir(parents=True, exist_ok=True)
    BENCH_OUT.mkdir(parents=True, exist_ok=True)

    datasets = []
    for label, target in SIZES:
        if target is None:
            datasets.append((label, FULL_LOG))
        else:
            p = create_slice(FULL_LOG, BENCH_DATA / f"HDFS_{label}.log", target)
            datasets.append((label, p))

    raw_rows = []
    summary_rows = []
    tmp_csv = BENCH_OUT / "_tmp_out.csv"

    for label, path in datasets:
        size_mib = path.stat().st_size / (1024 ** 2)
        print(f"\n========== DATASET: {label} ({size_mib:.2f} MiB) ==========")

        # 1. Sequential baseline
        seq_totals, seq_cores = [], []
        seq_ref = None
        for r in range(1, REPS + 1):
            proc = subprocess.run(
                [str(SEQ_EXE), str(path), str(tmp_csv), "10"],
                capture_output=True, text=True, check=True
            )
            d = parse_output(proc.stdout, is_omp=False)
            seq_ref = d
            seq_totals.append(d["t_total"])
            seq_cores.append(d["t_core"])
            raw_rows.append({"dataset": label, "mode": "SEQ", "threads": 1, "rep": r, **d})
            print(f"  SEQ rep {r}: total={d['t_total']:.4f}s (io={d['t_io']:.4f}s, cmp={d['t_compute']:.4f}s, wr={d['t_write']:.4f}s)")

        t_seq_med, t_seq_min, t_seq_max, t_seq_sd, t_seq_iqr = stats_of(seq_totals)
        c_seq_med, *_ = stats_of(seq_cores)

        summary_rows.append({
            "dataset": label,
            "size_mib": round(size_mib, 2),
            "mode": "SEQ",
            "threads": 1,
            "t_total_med": round(t_seq_med, 4),
            "t_total_min": round(t_seq_min, 4),
            "t_total_max": round(t_seq_max, 4),
            "t_total_sd": round(t_seq_sd, 4),
            "t_total_iqr": round(t_seq_iqr, 4),
            "t_core_med": round(c_seq_med, 4),
            "speedup_total": 1.0,
            "efficiency_total": 1.0,
            "cost_total": round(t_seq_med, 4),
            "speedup_core": 1.0,
            "efficiency_core": 1.0,
            "cost_core": round(c_seq_med, 4),
            "distinct_blk": seq_ref["distinct_blk"],
            "matched": seq_ref["matched"],
            "multi_dist": seq_ref["multi_dist"],
            "ok": True,
        })

        # 2. OpenMP parallel
        for th in THREADS:
            tot_list, core_list = [], []
            ok_all = True
            last_d = None
            for r in range(1, REPS + 1):
                proc = subprocess.run(
                    [str(OMP_EXE), str(path), str(th), str(tmp_csv), "10"],
                    capture_output=True, text=True, check=True
                )
                d = parse_output(proc.stdout, is_omp=True)
                last_d = d
                if d["matched"] != seq_ref["matched"] or d["distinct_blk"] != seq_ref["distinct_blk"]:
                    ok_all = False
                tot_list.append(d["t_total"])
                core_list.append(d["t_core"])
                raw_rows.append({"dataset": label, "mode": "OMP", "threads": th, "rep": r, **d})
                print(f"  OMP t={th:2d} rep {r}: total={d['t_total']:.4f}s (par={d['t_parallel']:.4f}s, merge={d['t_merge']:.4f}s, wr={d['t_write']:.4f}s) {'OK' if ok_all else 'MISMATCH!'}")

            med, mn, mx, sd, iqr = stats_of(tot_list)
            c_med, *_ = stats_of(core_list)
            sp_tot = t_seq_med / med if med > 0 else 0.0
            eff_tot = sp_tot / th
            cost_tot = th * med
            sp_core = c_seq_med / c_med if c_med > 0 else 0.0
            eff_core = sp_core / th
            cost_core = th * c_med

            summary_rows.append({
                "dataset": label,
                "size_mib": round(size_mib, 2),
                "mode": "OMP",
                "threads": th,
                "t_total_med": round(med, 4),
                "t_total_min": round(mn, 4),
                "t_total_max": round(mx, 4),
                "t_total_sd": round(sd, 4),
                "t_total_iqr": round(iqr, 4),
                "t_core_med": round(c_med, 4),
                "speedup_total": round(sp_tot, 3),
                "efficiency_total": round(eff_tot, 3),
                "cost_total": round(cost_tot, 4),
                "speedup_core": round(sp_core, 3),
                "efficiency_core": round(eff_core, 3),
                "cost_core": round(cost_core, 4),
                "distinct_blk": last_d["distinct_blk"],
                "matched": last_d["matched"],
                "multi_dist": last_d["multi_dist"],
                "ok": ok_all,
            })

    if tmp_csv.exists():
        tmp_csv.unlink()

    with open(BENCH_OUT / "raw_runs.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(raw_rows[0].keys()))
        w.writeheader()
        w.writerows(raw_rows)

    with open(BENCH_OUT / "summary_matrix.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(summary_rows[0].keys()))
        w.writeheader()
        w.writerows(summary_rows)

    print("\n================ SUMMARY MATRIX ================")
    hdr = f"{'Dataset':<7} {'Mode':<4} {'P':>2} {'T_med(s)':>9} {'Min-Max(s)':>17} {'SD':>7} {'Sp(tot)':>8} {'Eff(tot)':>8} {'Cost(tot)':>10} {'Sp(core)':>8} {'Eff(core)':>9} {'Cost(core)':>10} {'OK'}"
    print(hdr)
    print("-" * len(hdr))
    for r in summary_rows:
        mm = f"{r['t_total_min']:.3f}-{r['t_total_max']:.3f}"
        print(f"{r['dataset']:<7} {r['mode']:<4} {r['threads']:>2} {r['t_total_med']:>9.4f} {mm:>17} {r['t_total_sd']:>7.4f} "
              f"{r['speedup_total']:>8.3f} {r['efficiency_total']:>8.3f} {r['cost_total']:>10.4f} "
              f"{r['speedup_core']:>8.3f} {r['efficiency_core']:>9.3f} {r['cost_core']:>10.4f} {r['ok']}")


if __name__ == "__main__":
    main()
