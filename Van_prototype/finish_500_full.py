import csv
import re
import statistics
import subprocess
from pathlib import Path

BASE = Path(__file__).resolve().parent
LOG_PATH = Path(r"C:\Users\Nguyễn Anh Văn\.gemini\antigravity\brain\d71fd6d9-2823-495c-a9a5-039856479b3d\.system_generated\tasks\task-144.log")
FULL_PATH = BASE.parent / "Parallel_Log_Processing" / "data" / "HDFS.log"
OMP_EXE = BASE / "prog1_omp.exe"
OUT_DIR = BASE / "bench_results"
TMP_CSV = OUT_DIR / "_tmp_tail.csv"


def parse_omp(text: str):
    def gf(p):
        m = re.search(p, text)
        return float(m.group(1)) if m else 0.0

    def gi(p):
        m = re.search(p, text)
        return int(m.group(1)) if m else 0

    return (
        gi(r"Total lines scanned\s*:\s*(\d+)"),
        gi(r"Distinct blk_ids\s*:\s*(\d+)"),
        gf(r"T_total\s*:\s*([0-9.]+)\s*s"),
        gf(r"T_parallel\s*:\s*([0-9.]+)\s*s"),
        gf(r"max thread IO=([0-9.]+)\s*s"),
        gf(r"max thread compute=([0-9.]+)\s*s"),
        gf(r"T_merge\s*:\s*([0-9.]+)\s*s"),
        gf(r"T_rollup_topk\s*:\s*([0-9.]+)\s*s"),
        gf(r"T_write\s*:\s*([0-9.]+)\s*s"),
    )


def stats(vals):
    s = sorted(vals)
    sd = statistics.stdev(s) if len(s) > 1 else 0.0
    return statistics.median(s), s[0], s[-1], sd


def main():
    log_text = LOG_PATH.read_text(encoding="utf-8")

    # Parse completed runs from task-144.log
    datasets = {}
    cur_ds = None
    for line in log_text.splitlines():
        if "BENCHMARK: 500MB" in line:
            cur_ds = "500MB"
            datasets[cur_ds] = {"SEQ": [], "OMP": {}}
        elif "BENCHMARK: FULL" in line:
            cur_ds = "FULL"
            datasets[cur_ds] = {"SEQ": [], "OMP": {}}
        elif cur_ds and "SEQ rep" in line:
            m = re.search(r"total=([0-9.]+)s \(io=([0-9.]+)s, cmp=([0-9.]+)s, wr=([0-9.]+)s\)", line)
            if m:
                tot, io, cmp, wr = map(float, m.groups())
                datasets[cur_ds]["SEQ"].append((tot, io + cmp))
        elif cur_ds and "OMP t=" in line:
            m = re.search(
                r"OMP t=\s*(\d+) rep \d+: total=([0-9.]+)s \(par=([0-9.]+)s, io=([0-9.]+)s, cmp=([0-9.]+)s, merge=([0-9.]+)s, wr=([0-9.]+)s\)",
                line,
            )
            if m:
                th = int(m.group(1))
                tot, par, io, cmp, mrg, wr = map(float, m.groups()[1:])
                datasets[cur_ds]["OMP"].setdefault(th, []).append((tot, tot - wr))

    # Run remaining 6 runs on FULL
    print("=== Running remaining 6 runs on FULL ===")
    for th, reps in [(8, [5]), (12, [1, 2, 3, 4, 5])]:
        for r in reps:
            p = subprocess.run([str(OMP_EXE), str(FULL_PATH), str(th), str(TMP_CSV), "10"],
                               capture_output=True, text=True, check=True)
            lines, blk, tot, par, io, cmp, mrg, rup, wr = parse_omp(p.stdout)
            ok = (lines == 11175629 and blk == 575061)
            status = "OK" if ok else "MISMATCH"
            print(f"  OMP t={th:2d} rep {r}: total={tot:.4f}s (par={par:.4f}s, io={io:.4f}s, cmp={cmp:.4f}s, merge={mrg:.4f}s, wr={wr:.4f}s) {status}")
            datasets["FULL"]["OMP"].setdefault(th, []).append((tot, par + mrg + rup))

    if TMP_CSV.exists():
        TMP_CSV.unlink()

    summary_rows = []
    for ds in ["500MB", "FULL"]:
        print(f"\n=== SUMMARY {ds} ===")
        tseq, tmn, tmx, tsd = stats([x[0] for x in datasets[ds]["SEQ"]])
        cseq, *_ = stats([x[1] for x in datasets[ds]["SEQ"]])
        print(f"SEQ  P= 1 (n={len(datasets[ds]['SEQ'])}) | T_med={tseq:.4f}s ({tmn:.3f}-{tmx:.3f}, SD={tsd:.4f}) | "
              f"Sp(tot)=1.000 Eff(tot)=1.000 Cost(tot)={tseq:.4f} | "
              f"T_core={cseq:.4f}s Sp(core)=1.000 Eff(core)=1.000 Cost(core)={cseq:.4f}")
        summary_rows.append({
            "dataset": ds, "mode": "SEQ", "P": 1, "n": len(datasets[ds]["SEQ"]),
            "t_total_med": round(tseq, 4), "t_min": round(tmn, 4), "t_max": round(tmx, 4), "t_sd": round(tsd, 4),
            "t_core_med": round(cseq, 4),
            "sp_tot": 1.0, "eff_tot": 1.0, "cost_tot": round(tseq, 4),
            "sp_core": 1.0, "eff_core": 1.0, "cost_core": round(cseq, 4),
        })
        for th in sorted(datasets[ds]["OMP"]):
            vals = datasets[ds]["OMP"][th]
            med, mn, mx, sd = stats([x[0] for x in vals])
            cmed, *_ = stats([x[1] for x in vals])
            spt, efft, costt = tseq / med, (tseq / med) / th, th * med
            spc, effc, costc = cseq / cmed, (cseq / cmed) / th, th * cmed
            print(f"OMP  P={th:>2} (n={len(vals)}) | T_med={med:.4f}s ({mn:.3f}-{mx:.3f}, SD={sd:.4f}) | "
                  f"Sp(tot)={spt:.3f} Eff(tot)={efft:.3f} Cost(tot)={costt:.4f} | "
                  f"T_core={cmed:.4f}s Sp(core)={spc:.3f} Eff(core)={effc:.3f} Cost(core)={costc:.4f}")
            summary_rows.append({
                "dataset": ds, "mode": "OMP", "P": th, "n": len(vals),
                "t_total_med": round(med, 4), "t_min": round(mn, 4), "t_max": round(mx, 4), "t_sd": round(sd, 4),
                "t_core_med": round(cmed, 4),
                "sp_tot": round(spt, 3), "eff_tot": round(efft, 3), "cost_tot": round(costt, 4),
                "sp_core": round(spc, 3), "eff_core": round(effc, 3), "cost_core": round(costc, 4),
            })

    with open(OUT_DIR / "summary_500_full.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(summary_rows[0].keys()))
        w.writeheader()
        w.writerows(summary_rows)


if __name__ == "__main__":
    main()
