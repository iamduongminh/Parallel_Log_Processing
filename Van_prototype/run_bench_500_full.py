import csv
import re
import statistics
import subprocess
from pathlib import Path

BASE = Path(__file__).resolve().parent
SEQ_EXE = BASE / "prog1_seq.exe"
OMP_EXE = BASE / "prog1_omp.exe"
OUT_DIR = BASE / "bench_results"
TMP_CSV = OUT_DIR / "_tmp_500_full.csv"

DATASETS = [
    ("500MB", BASE / "bench_data" / "HDFS_500MB.log"),
    ("FULL", BASE.parent / "Parallel_Log_Processing" / "data" / "HDFS.log"),
]
THREADS = [1, 2, 4, 6, 8, 12]
REPS = 5


def parse(text: str, is_omp: bool) -> dict:
    def gf(p):
        m = re.search(p, text)
        return float(m.group(1)) if m else 0.0

    def gi(p):
        m = re.search(p, text)
        return int(m.group(1)) if m else 0

    d = {
        "total_lines": gi(r"Total lines scanned\s*:\s*(\d+)"),
        "distinct_blk": gi(r"Distinct blk_ids\s*:\s*(\d+)"),
        "matched": gi(r"Matched \(blk, event\) pairs\s*:\s*(\d+)"),
        "t_init": gf(r"T_init\s*:\s*([0-9.]+)\s*s"),
        "t_write": gf(r"T_write\s*:\s*([0-9.]+)\s*s"),
        "t_total": gf(r"T_total\s*:\s*([0-9.]+)\s*s"),
    }
    if is_omp:
        d["t_io"] = gf(r"max thread IO=([0-9.]+)\s*s")
        d["t_compute"] = gf(r"max thread compute=([0-9.]+)\s*s")
        d["t_parallel"] = gf(r"T_parallel\s*:\s*([0-9.]+)\s*s")
        d["t_merge"] = gf(r"T_merge\s*:\s*([0-9.]+)\s*s")
        d["t_rollup"] = gf(r"T_rollup_topk\s*:\s*([0-9.]+)\s*s")
        d["t_core"] = d["t_parallel"] + d["t_merge"] + d["t_rollup"]
    else:
        d["t_io"] = gf(r"T_io\s*:\s*([0-9.]+)\s*s")
        d["t_compute"] = gf(r"T_compute\s*:\s*([0-9.]+)\s*s")
        d["t_parallel"] = 0.0
        d["t_merge"] = 0.0
        d["t_rollup"] = 0.0
        d["t_core"] = d["t_io"] + d["t_compute"]
    return d


def stats(vals):
    s = sorted(vals)
    sd = statistics.stdev(s) if len(s) > 1 else 0.0
    return statistics.median(s), s[0], s[-1], sd


def main():
    OUT_DIR.mkdir(exist_ok=True)
    raw = []
    summary = []

    for label, path in DATASETS:
        size_mib = path.stat().st_size / (1024 ** 2)
        print(f"\n=== BENCHMARK: {label} ({size_mib:.2f} MiB) ===")

        seq_tot, seq_core, seq_ref = [], [], None
        for r in range(1, REPS + 1):
            p = subprocess.run([str(SEQ_EXE), str(path), str(TMP_CSV), "10"],
                               capture_output=True, text=True, check=True)
            d = parse(p.stdout, False)
            seq_ref = d
            seq_tot.append(d["t_total"])
            seq_core.append(d["t_core"])
            raw.append({"dataset": label, "mode": "SEQ", "threads": 1, "rep": r, **d})
            print(f"  SEQ rep {r}: total={d['t_total']:.4f}s "
                  f"(io={d['t_io']:.4f}s, cmp={d['t_compute']:.4f}s, wr={d['t_write']:.4f}s)")

        tseq_med, tseq_min, tseq_max, tseq_sd = stats(seq_tot)
        cseq_med, *_ = stats(seq_core)
        summary.append({
            "dataset": label, "mode": "SEQ", "P": 1,
            "t_total_med": round(tseq_med, 4), "t_min": round(tseq_min, 4),
            "t_max": round(tseq_max, 4), "t_sd": round(tseq_sd, 4),
            "t_core_med": round(cseq_med, 4),
            "sp_tot": 1.0, "eff_tot": 1.0, "cost_tot": round(tseq_med, 4),
            "sp_core": 1.0, "eff_core": 1.0, "cost_core": round(cseq_med, 4),
            "ok": True,
        })

        for th in THREADS:
            tl, cl, ok_all = [], [], True
            for r in range(1, REPS + 1):
                p = subprocess.run([str(OMP_EXE), str(path), str(th), str(TMP_CSV), "10"],
                                   capture_output=True, text=True, check=True)
                d = parse(p.stdout, True)
                if d["matched"] != seq_ref["matched"] or d["distinct_blk"] != seq_ref["distinct_blk"]:
                    ok_all = False
                tl.append(d["t_total"])
                cl.append(d["t_core"])
                raw.append({"dataset": label, "mode": "OMP", "threads": th, "rep": r, **d})
                print(f"  OMP t={th:2d} rep {r}: total={d['t_total']:.4f}s "
                      f"(par={d['t_parallel']:.4f}s, io={d['t_io']:.4f}s, cmp={d['t_compute']:.4f}s, "
                      f"merge={d['t_merge']:.4f}s, wr={d['t_write']:.4f}s) {'OK' if ok_all else 'MISMATCH'}")

            med, mn, mx, sd = stats(tl)
            cmed, *_ = stats(cl)
            summary.append({
                "dataset": label, "mode": "OMP", "P": th,
                "t_total_med": round(med, 4), "t_min": round(mn, 4),
                "t_max": round(mx, 4), "t_sd": round(sd, 4),
                "t_core_med": round(cmed, 4),
                "sp_tot": round(tseq_med / med, 3),
                "eff_tot": round((tseq_med / med) / th, 3),
                "cost_tot": round(th * med, 4),
                "sp_core": round(cseq_med / cmed, 3),
                "eff_core": round((cseq_med / cmed) / th, 3),
                "cost_core": round(th * cmed, 4),
                "ok": ok_all,
            })

    if TMP_CSV.exists():
        TMP_CSV.unlink()

    with open(OUT_DIR / "raw_500_full.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(raw[0].keys()))
        w.writeheader()
        w.writerows(raw)

    with open(OUT_DIR / "summary_500_full.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(summary[0].keys()))
        w.writeheader()
        w.writerows(summary)

    print("\n=== SUMMARY 500MB & FULL ===")
    for r in summary:
        print(f"{r['dataset']:<6} {r['mode']:<4} P={r['P']:>2} | T_med={r['t_total_med']:.4f}s "
              f"({r['t_min']:.3f}-{r['t_max']:.3f}, SD={r['t_sd']:.4f}) | "
              f"Sp(tot)={r['sp_tot']:.3f} Eff(tot)={r['eff_tot']:.3f} Cost(tot)={r['cost_tot']:.4f} | "
              f"T_core={r['t_core_med']:.4f}s Sp(core)={r['sp_core']:.3f} Eff(core)={r['eff_core']:.3f} "
              f"Cost(core)={r['cost_core']:.4f} | OK={r['ok']}")


if __name__ == "__main__":
    main()
