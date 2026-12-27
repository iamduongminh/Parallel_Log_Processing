import json
import os
import platform
import subprocess
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "outputs" / "raw"
STATS_DIR = ROOT / "outputs" / "statistics"
BUILD = ROOT / "build"

DOT_EXE = BUILD / "dot_product.exe"
SEQ_EXE = BUILD / "prog1_seq.exe"
OMP_EXE = BUILD / "prog1_omp.exe"
SHARD_EXE = BUILD / "prog1_omp_shard.exe"

DATA_10 = ROOT / "data" / "benchmark" / "HDFS_10pct.log"
DATA_50 = ROOT / "data" / "benchmark" / "HDFS_50pct.log"
DATA_100 = ROOT / "data" / "dataset" / "HDFS_v1" / "HDFS.log"


def run_line(cmd: list[str]) -> str:
    return subprocess.run(cmd, capture_output=True, text=True, check=True).stdout.strip()


def capture_env_info(runs: int, threads_list: list[int]) -> None:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    STATS_DIR.mkdir(parents=True, exist_ok=True)
    gcc_ver = "unknown"
    try:
        gcc_ver = subprocess.run(["gcc", "--version"], capture_output=True, text=True).stdout.splitlines()[0]
    except Exception:
        pass

    cpu_name = platform.processor()
    ram_gb = 0.0
    if sys.platform == "win32":
        try:
            ps_cpu = subprocess.run(
                ["powershell", "-Command", "(Get-CimInstance Win32_Processor).Name"],
                capture_output=True, text=True,
            ).stdout.strip()
            if ps_cpu:
                cpu_name = ps_cpu
            ps_ram = subprocess.run(
                ["powershell", "-Command", "[math]::Round((Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory/1GB,1)"],
                capture_output=True, text=True,
            ).stdout.strip()
            if ps_ram:
                ram_gb = float(ps_ram)
        except Exception:
            pass

    info = {
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "os": platform.platform(),
        "cpu_model": cpu_name,
        "logical_processors": os.cpu_count(),
        "ram_gb": ram_gb,
        "compiler": gcc_ver,
        "compile_flags": "-O2 -std=gnu11 -fopenmp -Wall -Wextra",
        "python": platform.python_version(),
        "runs_per_config": runs,
        "threads_tested": threads_list,
        "cache_mode": "warm page cache (1 warmup run discarded per dataset)",
    }
    (RAW_DIR / "env_info.json").write_text(json.dumps(info, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Saved env_info.json ({gcc_ver})")


def run_bench_a1(runs: int, threads_list: list[int], quick: bool) -> None:
    print("\n=== BENCHMARK A1 (DOT PRODUCT) ===")
    sizes = [1_000_000, 5_000_000] if quick else [5_000_000, 25_000_000, 100_000_000]
    out_csv = RAW_DIR / "bench_a1.csv"
    with open(out_csv, "w", encoding="utf-8") as f:
        f.write("N,threads,method,run,result,correct,time_ms\n")
        for n in sizes:
            for t in threads_list:
                out = subprocess.run(
                    [str(DOT_EXE), "--bench", str(n), str(t), str(runs)],
                    capture_output=True, text=True, check=True,
                ).stdout
                f.write(out)
                print(f"  N={n:,} t={t}")
    print(f"Saved {out_csv}")


def write_bench_runs(fp, cmd_base: list[str], runs: int, desc: str) -> None:
    for r in range(1, runs + 1):
        parts = run_line(cmd_base).split(",")
        parts.insert(4, str(r))
        fp.write(",".join(parts) + "\n")
        fp.flush()
    print(f"  {desc}")


def run_bench_a2(runs: int, threads_list: list[int], quick: bool) -> None:
    print("\n=== BENCHMARK A2 (HDFS LOG ANALYTICS) ===")
    datasets = [("10pct", DATA_10), ("50pct", DATA_50)]
    if not quick:
        datasets.append(("100pct", DATA_100))

    out_csv = RAW_DIR / "bench_a2.csv"
    with open(out_csv, "w", encoding="utf-8") as f:
        f.write("dataset,method,io,threads,run,bytes,lines,unique_blocks,t_io_ms,t_compute_ms,t_merge_ms,t_topk_ms,t_total_ms\n")
        for label, log_path in datasets:
            if not log_path.exists():
                print(f"  SKIP {label}: missing {log_path}")
                continue
            print(f"\n  Dataset={label} (warmup...)")
            run_line([str(SEQ_EXE), str(log_path), "--io", "mmap", "--k", "10", "--window", "3600", "--bench", "--label", label])

            for io_mode in ("stream", "mmap"):
                write_bench_runs(
                    f,
                    [str(SEQ_EXE), str(log_path), "--io", io_mode, "--k", "10", "--window", "3600", "--bench", "--label", label],
                    runs,
                    f"seq {io_mode}",
                )

            for method in ("static", "dynamic", "guided"):
                for t in threads_list:
                    write_bench_runs(
                        f,
                        [str(OMP_EXE), str(log_path), "--threads", str(t), "--method", method, "--io", "mmap",
                         "--chunk-mb", "4", "--k", "10", "--window", "3600", "--bench", "--label", label],
                        runs,
                        f"{method} mmap t={t}",
                    )

            for t in threads_list:
                write_bench_runs(
                    f,
                    [str(OMP_EXE), str(log_path), "--threads", str(t), "--method", "static", "--io", "stream",
                     "--chunk-mb", "4", "--k", "10", "--window", "3600", "--bench", "--label", label],
                    runs,
                    f"static stream t={t}",
                )

            for t in threads_list:
                write_bench_runs(
                    f,
                    [str(SHARD_EXE), str(log_path), "--threads", str(t), "--io", "mmap",
                     "--chunk-mb", "4", "--k", "10", "--window", "3600", "--bench", "--label", label],
                    runs,
                    f"sharded mmap t={t}",
                )

            if label == "100pct":
                for t in threads_list:
                    write_bench_runs(
                        f,
                        [str(SHARD_EXE), str(log_path), "--threads", str(t), "--io", "stream",
                         "--chunk-mb", "4", "--k", "10", "--window", "3600", "--bench", "--label", label],
                        runs,
                        f"sharded stream t={t}",
                    )

    print(f"Saved {out_csv}")


def run_chunk_and_query_benches(runs: int) -> None:
    if not DATA_100.exists():
        return
    print("\n=== CHUNK SENSITIVITY (100pct, t=6, mmap) ===")
    chunk_csv = STATS_DIR / "chunk_sensitivity.csv"
    with open(chunk_csv, "w", encoding="utf-8") as f:
        f.write("method,chunk_mb,run,t_io_ms,t_compute_ms,t_merge_ms,t_topk_ms,t_total_ms\n")
        for method in ("dynamic", "guided"):
            for cm in (1, 4, 8, 16, 64):
                for r in range(1, runs + 1):
                    parts = run_line([
                        str(OMP_EXE), str(DATA_100), "--threads", "6", "--method", method,
                        "--io", "mmap", "--chunk-mb", str(cm), "--k", "10", "--window", "3600",
                        "--bench", "--label", "100pct",
                    ]).split(",")
                    f.write(f"{method},{cm},{r},{parts[7]},{parts[8]},{parts[9]},{parts[10]},{parts[11]}\n")
                    f.flush()
                print(f"  {method} chunk={cm}MB")
    print(f"Saved {chunk_csv}")

    print("\n=== 3H BINARY SEARCH QUERY BENCH (100pct) ===")
    q_csv = STATS_DIR / "query_bench.csv"
    q_args = ["--from", "081109 210000", "--to", "081110 000000", "--k", "10", "--window", "3600", "--bench", "--label", "query_3h"]
    with open(q_csv, "w", encoding="utf-8") as f:
        f.write("method,io,threads,run,bytes,lines,unique_blocks,t_io_ms,t_compute_ms,t_merge_ms,t_topk_ms,t_total_ms\n")
        configs = [
            ("sequential", "stream", 1, [str(SEQ_EXE), str(DATA_100), "--io", "stream"] + q_args),
            ("sequential", "mmap", 1, [str(SEQ_EXE), str(DATA_100), "--io", "mmap"] + q_args),
            ("static", "stream", 6, [str(OMP_EXE), str(DATA_100), "--threads", "6", "--method", "static", "--io", "stream"] + q_args),
            ("static", "mmap", 6, [str(OMP_EXE), str(DATA_100), "--threads", "6", "--method", "static", "--io", "mmap"] + q_args),
            ("sharded", "stream", 6, [str(SHARD_EXE), str(DATA_100), "--threads", "6", "--io", "stream"] + q_args),
            ("sharded", "mmap", 6, [str(SHARD_EXE), str(DATA_100), "--threads", "6", "--io", "mmap"] + q_args),
        ]
        for method, io_mode, t, cmd in configs:
            for r in range(1, runs + 1):
                parts = run_line(cmd).split(",")
                f.write(f"{method},{io_mode},{t},{r},{parts[4]},{parts[5]},{parts[6]},{parts[7]},{parts[8]},{parts[9]},{parts[10]},{parts[11]}\n")
                f.flush()
            print(f"  {method} {io_mode} t={t}")
    print(f"Saved {q_csv}")


def export_reference_results(quick: bool) -> None:
    target = DATA_100 if (DATA_100.exists() and not quick) else DATA_50
    if not target.exists():
        return
    print("\n=== EXPORT SUMMARY CSVS ===")
    subprocess.run([
        str(SEQ_EXE), str(target), "--io", "mmap", "--k", "10", "--window", "3600",
        "--out-dir", str(STATS_DIR / "full_result"),
    ], check=True)
    subprocess.run([
        str(SEQ_EXE), str(target), "--io", "mmap", "--k", "10", "--window", "3600",
        "--from", "081109 210000", "--to", "081110 000000",
        "--out-dir", str(STATS_DIR / "query_3h_result"),
    ], check=True)


def main() -> None:
    quick = "--quick" in sys.argv
    runs = 3 if quick else 5
    threads_list = [1, 2, 4, 6] if quick else [1, 2, 4, 6, 12]
    capture_env_info(runs, threads_list)
    run_bench_a1(runs, threads_list, quick)
    run_bench_a2(runs, threads_list, quick)
    if not quick:
        run_chunk_and_query_benches(runs)
    export_reference_results(quick)
    print("\nBENCHMARK COMPLETE")


if __name__ == "__main__":
    main()
