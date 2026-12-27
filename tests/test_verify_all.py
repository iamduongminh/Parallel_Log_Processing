import csv
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA_ROOT = ROOT / "data"
BUILD = ROOT / "build"
DOT_EXE = BUILD / "dot_product.exe"
SEQ_EXE = BUILD / "prog1_seq.exe"
OMP_EXE = BUILD / "prog1_omp.exe"
SHARD_EXE = BUILD / "prog1_omp_shard.exe"
WIN_EXE = BUILD / "prog2_timewindow.exe"

SAMPLE_LOG = DATA_ROOT / "sample" / "HDFS_sample.log"
FULL_LOG = DATA_ROOT / "dataset" / "HDFS_v1" / "HDFS.log"
ORACLE_CSV = DATA_ROOT / "dataset" / "HDFS_v1" / "preprocessed" / "Event_occurrence_matrix.csv"

OUTPUT_FILES = [
    "event_counts.csv",
    "summary_counts.csv",
    "topk_events.csv",
    "topk_blocks.csv",
    "time_windows.csv",
    "query_result.csv",
]

METHODS = ["static", "dynamic", "guided"]
IO_MODES = ["stream", "mmap"]


def run_cmd(cmd: list[str]) -> str:
    return subprocess.run(cmd, capture_output=True, text=True, check=True).stdout


def compare_dirs(dir_ref: Path, dir_test: Path, label: str) -> None:
    for fname in OUTPUT_FILES:
        if fname == "query_result.csv":
            with open(dir_ref / fname, "r", encoding="utf-8") as f1, open(dir_test / fname, "r", encoding="utf-8") as f2:
                r1 = next(csv.DictReader(f1))
                r2 = next(csv.DictReader(f2))
                for k in ("FromTs", "ToTs", "ByteFrom", "ByteTo", "BytesRead", "TotalEvents", "UniqueBlocks"):
                    if r1[k] != r2[k]:
                        raise AssertionError(f"Mismatch in {label} -> {fname} ({k}: {r1[k]} != {r2[k]})")
            continue
        ref = (dir_ref / fname).read_text(encoding="utf-8")
        got = (dir_test / fname).read_text(encoding="utf-8")
        if ref != got:
            raise AssertionError(f"Mismatch in {label} -> {fname}")


def test_a1() -> None:
    print("[1/5] Test A1 (dot_product.exe)...")
    out = run_cmd([str(DOT_EXE), "2000000", "6"])
    for name in ["1_sequential", "3_critical", "4_atomic", "5_reduction", "6_local_sum"]:
        line = next((l for l in out.splitlines() if l.startswith(name)), "")
        if "DUNG" not in line or "4000000" not in line:
            raise AssertionError(f"A1 failed for {name}: {line}")
    print("  PASS")


def test_a2_dataset(
    log_path: Path,
    threads_list: list[int],
    tag: str,
    from_ts: str | None = None,
    to_ts: str | None = None,
    write_matrix: bool = False,
    matrix_out: Path | None = None,
) -> tuple[dict[str, int], dict[str, str], str]:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        ref_dir = tmp_path / "seq_stream"
        common = [str(log_path), "--k", "10", "--window", "3600"]
        if from_ts and to_ts:
            common += ["--from", from_ts, "--to", to_ts]

        seq_cmd = [str(SEQ_EXE)] + common + ["--io", "stream", "--out-dir", str(ref_dir)]
        if write_matrix:
            seq_cmd.append("--write-matrix")
        out_seq = run_cmd(seq_cmd)
        print(f"  [seq stream] {out_seq.strip().splitlines()[-2]}")

        mmap_dir = tmp_path / "seq_mmap"
        run_cmd([str(SEQ_EXE)] + common + ["--io", "mmap", "--out-dir", str(mmap_dir)])
        compare_dirs(ref_dir, mmap_dir, f"{tag} | seq mmap")

        for method in METHODS:
            for io_mode in IO_MODES:
                for t in threads_list:
                    out_dir = tmp_path / f"{method}_{io_mode}_t{t}"
                    run_cmd(
                        [str(OMP_EXE)] + common
                        + ["--threads", str(t), "--method", method, "--io", io_mode, "--out-dir", str(out_dir)]
                    )
                    compare_dirs(ref_dir, out_dir, f"{tag} | {method} | {io_mode} | t={t}")
        print(f"  [omp] static/dynamic/guided x stream/mmap x {threads_list} OK")

        for io_mode in IO_MODES:
            for t in threads_list:
                out_dir = tmp_path / f"shard_{io_mode}_t{t}"
                run_cmd(
                    [str(SHARD_EXE)] + common
                    + ["--threads", str(t), "--io", io_mode, "--out-dir", str(out_dir)]
                )
                compare_dirs(ref_dir, out_dir, f"{tag} | shard | {io_mode} | t={t}")
        print(f"  [shard] stream/mmap x {threads_list} OK")

        if from_ts is None and to_ts is None:
            win_csv = tmp_path / "prog2.csv"
            run_cmd([str(WIN_EXE), str(log_path), "3600", "10", str(max(threads_list)), str(win_csv)])
            ref_win = (ref_dir / "time_windows.csv").read_text(encoding="utf-8")
            got_win = win_csv.read_text(encoding="utf-8")
            if ref_win != got_win:
                raise AssertionError(f"Mismatch in {tag} -> prog2_timewindow.csv")
            print("  [prog2] matches time_windows.csv OK")

        if write_matrix and matrix_out is not None:
            src_mat = ref_dir / "event_occurrence_matrix.csv"
            matrix_out.parent.mkdir(parents=True, exist_ok=True)
            matrix_out.write_bytes(src_mat.read_bytes())

        counts: dict[str, int] = {}
        with open(ref_dir / "event_counts.csv", "r", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                counts[row["EventId"]] = int(row["Count"])
        with open(ref_dir / "query_result.csv", "r", encoding="utf-8") as f:
            q_info = next(csv.DictReader(f))
        win_lines = (ref_dir / "time_windows.csv").read_text(encoding="utf-8").strip().splitlines()
        sample_win = win_lines[1] if len(win_lines) > 1 else ""
        return counts, q_info, sample_win


def count_lines_linear(log_path: Path, from_compact: str, to_compact: str) -> int:
    cnt = 0
    with open(log_path, "r", encoding="utf-8", errors="ignore") as f:
        for line in f:
            if len(line) < 13:
                continue
            ts = line[0:6] + line[7:13]
            if from_compact <= ts <= to_compact:
                cnt += 1
    return cnt


def verify_byte_boundaries(log_path: Path, byte_from: int, byte_to: int, from_compact: str, to_compact: str) -> None:
    with open(log_path, "rb") as f:
        file_size = f.seek(0, 2)
        assert 0 <= byte_from <= byte_to <= file_size
        assert (byte_to - byte_from) < file_size
        f.seek(byte_from)
        first_line = f.readline().decode("utf-8", errors="ignore")
        first_ts = first_line[0:6] + first_line[7:13]
        assert from_compact <= first_ts <= to_compact, f"Bad first_ts: {first_ts}"
        read_start = max(byte_from, byte_to - 1024)
        f.seek(read_start)
        last_line = f.read(byte_to - read_start).decode("utf-8", errors="ignore").strip().splitlines()[-1]
        last_ts = last_line[0:6] + last_line[7:13]
        assert from_compact <= last_ts <= to_compact, f"Bad last_ts: {last_ts}"
        if byte_from > 0:
            prev_start = max(0, byte_from - 1024)
            f.seek(prev_start)
            prev_line = f.read(byte_from - prev_start).decode("utf-8", errors="ignore").strip().splitlines()[-1]
            prev_ts = prev_line[0:6] + prev_line[7:13]
            assert prev_ts < from_compact, f"Missed line before byte_from: {prev_ts}"
        if byte_to < file_size:
            f.seek(byte_to)
            after_line = f.readline().decode("utf-8", errors="ignore")
            after_ts = after_line[0:6] + after_line[7:13]
            assert after_ts > to_compact, f"Missed line at byte_to: {after_ts}"
        ratio = (byte_to - byte_from) * 100.0 / file_size
        print(f"  PASS boundaries: {byte_to - byte_from:,} / {file_size:,} bytes ({ratio:.2f}%)")


def verify_oracle_matrix(counts: dict[str, int], matrix_path: Path) -> None:
    print("[5/5] Verify 575,061 x 29 matrix against Oracle...")
    if not ORACLE_CSV.exists():
        print("  SKIP (Oracle CSV missing)")
        return
    if counts.get("UNKNOWN", 0) != 0:
        raise AssertionError(f"UNKNOWN count != 0: {counts['UNKNOWN']}")

    got_rows: dict[str, list[int]] = {}
    with open(matrix_path, "r", encoding="utf-8") as f:
        reader = csv.reader(f)
        next(reader)
        for row in reader:
            got_rows[row[0]] = [int(x) for x in row[2:31]]

    oracle_totals = [0] * 29
    checked = 0
    mismatched_cells = 0
    missing_blocks = 0
    with open(ORACLE_CSV, "r", encoding="utf-8") as f:
        reader = csv.reader(f)
        next(reader)
        for row in reader:
            bid = row[0]
            expected = [int(x) for x in row[3:32]]
            for i in range(29):
                oracle_totals[i] += expected[i]
            got = got_rows.get(bid)
            if got is None:
                missing_blocks += 1
                continue
            for i in range(29):
                if got[i] != expected[i]:
                    mismatched_cells += 1
            checked += 1

    extra_blocks = len(got_rows) - checked
    if missing_blocks or extra_blocks or mismatched_cells:
        raise AssertionError(
            f"Oracle mismatch: missing={missing_blocks}, extra={extra_blocks}, cells={mismatched_cells}"
        )
    for i in range(29):
        if counts.get(f"E{i+1}", 0) != oracle_totals[i]:
            raise AssertionError(f"Column E{i+1} mismatch: {counts.get(f'E{i+1}', 0)} != {oracle_totals[i]}")

    total = sum(counts.get(f"E{i+1}", 0) for i in range(29))
    print(f"  PASS: {checked:,} blocks x 29 events = {checked * 29:,} cells matched (0 mismatches, total={total:,})")


def main() -> None:
    full_mode = "--full" in sys.argv
    for exe in (DOT_EXE, SEQ_EXE, OMP_EXE, SHARD_EXE, WIN_EXE):
        if not exe.exists():
            raise FileNotFoundError(f"Missing binary: {exe}")

    test_a1()

    print("[2/5] Test A2 on HDFS_sample.log (full)...")
    test_a2_dataset(SAMPLE_LOG, [1, 2, 4, 6], "sample_full")
    print("  PASS")

    print("[3/5] Test 3b Binary Search on HDFS_sample.log...")
    f_str, t_str = "081109 203520", "081109 203527"
    _, q_info, _ = test_a2_dataset(SAMPLE_LOG, [1, 2, 4, 6], "sample_query", f_str, t_str)
    exp = count_lines_linear(SAMPLE_LOG, "081109203520", "081109203527")
    got = int(q_info["TotalEvents"])
    assert got == exp, f"Sample query mismatch: got={got}, expected={exp}"
    verify_byte_boundaries(SAMPLE_LOG, int(q_info["ByteFrom"]), int(q_info["ByteTo"]), "081109203520", "081109203527")
    print(f"  PASS ({got:,} lines)")

    if full_mode:
        tmp_matrix = ROOT / "outputs" / "_verify_tmp" / "event_occurrence_matrix.csv"
        print("[4/5] Test A2 on full HDFS.log (1.47 GiB)...")
        counts, _, _ = test_a2_dataset(
            FULL_LOG, [6], "full", write_matrix=True, matrix_out=tmp_matrix
        )
        print("  Test 3b Binary Search on full HDFS.log...")
        _, q_full, _ = test_a2_dataset(FULL_LOG, [6], "full_query", "081109 210000", "081110 000000")
        verify_byte_boundaries(
            FULL_LOG, int(q_full["ByteFrom"]), int(q_full["ByteTo"]), "081109210000", "081110000000"
        )
        print(f"  PASS ({int(q_full['TotalEvents']):,} lines)")

        verify_oracle_matrix(counts, tmp_matrix)
        if tmp_matrix.exists():
            tmp_matrix.unlink()
        try:
            tmp_matrix.parent.rmdir()
        except OSError:
            pass
    else:
        print("[4/5]-[5/5] SKIP (pass --full to verify 1.47 GiB HDFS.log and Oracle matrix)")

    print("ALL TESTS PASSED")


if __name__ == "__main__":
    main()
