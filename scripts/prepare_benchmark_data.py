import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FULL_LOG = ROOT / "data" / "dataset" / "HDFS_v1" / "HDFS.log"
BENCH_DIR = ROOT / "data" / "benchmark"

SPLITS = [
    ("HDFS_10pct.log", 1_117_563),
    ("HDFS_50pct.log", 5_587_815),
]


def main() -> None:
    force = "--force" in sys.argv
    if not FULL_LOG.exists():
        print(f"Missing dataset: {FULL_LOG}")
        return
    BENCH_DIR.mkdir(parents=True, exist_ok=True)
    if not force and all((BENCH_DIR / name).exists() for name, _ in SPLITS):
        print("Benchmark splits already exist (use --force to regenerate).")
        return

    out_files = [(open(BENCH_DIR / name, "wb"), limit, name, BENCH_DIR / name) for name, limit in SPLITS]
    max_limit = max(limit for _, limit, _, _ in out_files)
    line_num = 0
    with open(FULL_LOG, "rb") as src:
        for line in src:
            line_num += 1
            for fp, limit, _, _ in out_files:
                if line_num <= limit:
                    fp.write(line)
            if line_num >= max_limit:
                break

    for fp, limit, name, path in out_files:
        fp.close()
        size_mb = path.stat().st_size / (1024 * 1024)
        print(f"Created {name}: {limit:,} lines ({size_mb:.1f} MB)")


if __name__ == "__main__":
    main()
