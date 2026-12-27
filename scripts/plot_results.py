from pathlib import Path
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "outputs" / "raw"
STATS_DIR = ROOT / "outputs" / "statistics"
FIG_DIR = ROOT / "outputs" / "figures"

plt.rcParams.update({
    "figure.dpi": 150,
    "savefig.dpi": 300,
    "font.size": 10,
    "axes.grid": True,
    "grid.alpha": 0.3,
})


def summarize_and_plot_a1() -> None:
    csv_path = RAW_DIR / "bench_a1.csv"
    if not csv_path.exists():
        return
    df = pd.read_csv(csv_path)
    grp = df.groupby(["N", "method", "threads"])["time_ms"]
    summary = grp.agg(runs="count", median_ms="median", min_ms="min", max_ms="max", std_ms="std").reset_index()
    q1 = grp.quantile(0.25).reset_index(name="q1_ms")
    q3 = grp.quantile(0.75).reset_index(name="q3_ms")
    summary = summary.merge(q1, on=["N", "method", "threads"]).merge(q3, on=["N", "method", "threads"])
    summary["iqr_ms"] = summary["q3_ms"] - summary["q1_ms"]

    t1_map = summary[summary["method"] == "sequential"].set_index("N")["median_ms"].to_dict()
    summary["t1_ms"] = summary["N"].map(t1_map)
    summary["speedup"] = summary["t1_ms"] / summary["median_ms"]
    summary["efficiency"] = summary["speedup"] / summary["threads"]
    summary.to_csv(STATS_DIR / "summary_a1.csv", index=False)

    max_n = summary["N"].max()
    sub = summary[(summary["N"] == max_n) & (summary["method"].isin(["reduction", "local_sum"]))]
    if sub.empty:
        return

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.5))
    threads = sorted(sub["threads"].unique())
    ax1.plot(threads, threads, "k--", label="Ideal (Sp = p)", alpha=0.55)
    for m, mk in (("reduction", "o"), ("local_sum", "s")):
        ms = sub[sub["method"] == m].sort_values("threads")
        ax1.plot(ms["threads"], ms["speedup"], marker=mk, linewidth=2, label=m)
        ax2.plot(ms["threads"], ms["efficiency"], marker=mk, linewidth=2, label=m)

    ax1.set_title(f"A1 Dot Product - Speedup (N={max_n:,})")
    ax1.set_xlabel("Threads")
    ax1.set_ylabel("Speedup (T1 / Tp)")
    ax1.set_xticks(threads)
    ax1.legend()

    ax2.axhline(1.0, color="k", linestyle="--", alpha=0.55, label="Ideal (Ep = 1.0)")
    ax2.set_title(f"A1 Dot Product - Efficiency (N={max_n:,})")
    ax2.set_xlabel("Threads")
    ax2.set_ylabel("Efficiency (Sp / p)")
    ax2.set_xticks(threads)
    ax2.set_ylim(0, 1.2)
    ax2.legend()

    fig.tight_layout()
    fig.savefig(FIG_DIR / "a1_speedup_efficiency.png")
    plt.close(fig)
    print("Exported summary_a1.csv & a1_speedup_efficiency.png")


def summarize_and_plot_a2() -> None:
    csv_path = RAW_DIR / "bench_a2.csv"
    if not csv_path.exists():
        return
    df = pd.read_csv(csv_path)
    df["compute_merge_ms"] = df["t_compute_ms"] + df["t_merge_ms"]

    grp = df.groupby(["dataset", "method", "io", "threads"])
    summary = grp["t_total_ms"].agg(
        runs="count",
        median_total_ms="median",
        min_total_ms="min",
        max_total_ms="max",
        std_total_ms="std",
    ).reset_index()
    q1 = grp["t_total_ms"].quantile(0.25).reset_index(name="q1_total_ms")
    q3 = grp["t_total_ms"].quantile(0.75).reset_index(name="q3_total_ms")
    med_parts = grp[["t_io_ms", "t_compute_ms", "t_merge_ms", "t_topk_ms", "compute_merge_ms"]].median().reset_index()
    summary = (
        summary.merge(q1, on=["dataset", "method", "io", "threads"])
        .merge(q3, on=["dataset", "method", "io", "threads"])
        .merge(med_parts, on=["dataset", "method", "io", "threads"])
    )
    summary["iqr_total_ms"] = summary["q3_total_ms"] - summary["q1_total_ms"]

    seq = summary[summary["method"] == "sequential"]
    t1_total = seq.set_index(["dataset", "io"])["median_total_ms"].to_dict()
    t1_comp = seq.set_index(["dataset", "io"])["compute_merge_ms"].to_dict()
    t1_stream = seq[seq["io"] == "stream"].set_index("dataset")["median_total_ms"].to_dict()

    summary["speedup_total"] = [
        t1_total[(d, io)] / tot for d, io, tot in zip(summary["dataset"], summary["io"], summary["median_total_ms"])
    ]
    summary["efficiency_total"] = summary["speedup_total"] / summary["threads"]
    summary["speedup_compute"] = [
        t1_comp[(d, io)] / cm for d, io, cm in zip(summary["dataset"], summary["io"], summary["compute_merge_ms"])
    ]
    summary["efficiency_compute"] = summary["speedup_compute"] / summary["threads"]
    summary["speedup_vs_seq_stream"] = summary["dataset"].map(t1_stream) / summary["median_total_ms"]
    summary.to_csv(STATS_DIR / "summary_a2.csv", index=False)

    order = [d for d in ["10pct", "50pct", "100pct"] if d in summary["dataset"].unique()]
    main_ds = order[-1]
    sub = summary[(summary["dataset"] == main_ds) & (summary["io"] == "mmap") & (summary["method"] != "sequential")]
    if sub.empty:
        return

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.2, 4.8))
    threads = sorted(sub["threads"].unique())
    ax1.plot(threads, threads, "k--", label="Ideal (Sp = p)", alpha=0.5)
    for m, col in (("static", "#4C78A8"), ("dynamic", "#F58518"), ("guided", "#54A24B"), ("sharded", "#E45756")):
        ms = sub[sub["method"] == m].sort_values("threads")
        if ms.empty:
            continue
        ax1.plot(ms["threads"], ms["speedup_compute"], marker="o", linewidth=2, color=col, label=f"{m} (Compute+Merge)")
        ax1.plot(ms["threads"], ms["speedup_total"], marker="^", linestyle=":", linewidth=1.4, color=col, label=f"{m} (Total)")
        ax2.plot(ms["threads"], ms["efficiency_total"], marker="o", linewidth=2, color=col, label=f"{m} (Total)")

    ax1.set_title(f"A2 HDFS Log - Speedup ({main_ds}, mmap)")
    ax1.set_xlabel("Threads")
    ax1.set_ylabel("Speedup (T1 / Tp)")
    ax1.set_xticks(threads)
    ax1.legend(fontsize=7.5, ncol=2)

    ax2.axhline(1.0, color="k", linestyle="--", alpha=0.5, label="Ideal (Ep = 1.0)")
    ax2.set_title(f"A2 HDFS Log - Efficiency ({main_ds}, mmap)")
    ax2.set_xlabel("Threads")
    ax2.set_ylabel("Efficiency (Sp / p)")
    ax2.set_xticks(threads)
    ax2.set_ylim(0, 1.2)
    ax2.legend(fontsize=8)

    fig.tight_layout()
    fig.savefig(FIG_DIR / "a2_speedup_efficiency.png")
    plt.close(fig)

    rows = []
    def pick(method: str, io_mode: str, t: int, label: str) -> None:
        r = summary[
            (summary["dataset"] == main_ds) & (summary["method"] == method)
            & (summary["io"] == io_mode) & (summary["threads"] == t)
        ]
        if not r.empty:
            d = r.iloc[0].to_dict()
            d["label"] = label
            rows.append(d)

    pick("sequential", "stream", 1, "seq\n(stream)")
    pick("static", "stream", 12, "static 12t\n(stream)")
    for t in threads:
        pick("static", "mmap", t, f"static {t}t\n(mmap)")
    pick("sharded", "mmap", max(threads), f"sharded {max(threads)}t\n(mmap)")

    if rows:
        bd = pd.DataFrame(rows)
        fig, ax = plt.subplots(figsize=(10, 4.9))
        x = np.arange(len(bd))
        b1 = bd["t_io_ms"].values
        b2 = bd["t_compute_ms"].values
        b3 = bd["t_merge_ms"].values
        b4 = bd["t_topk_ms"].values
        ax.bar(x, b1, label="I/O (read/mmap)", color="#4C78A8")
        ax.bar(x, b2, bottom=b1, label="Compute (parse+count+flush)", color="#F58518")
        ax.bar(x, b3, bottom=b1 + b2, label="Merge", color="#E45756")
        ax.bar(x, b4, bottom=b1 + b2 + b3, label="Rollup / Top-k", color="#72B7B2")
        for i, tot in enumerate(bd["median_total_ms"].values):
            ax.text(i, tot + max(bd["median_total_ms"].max() * 0.015, 10), f"{tot:.0f}", ha="center", va="bottom", fontsize=8)
        ax.set_xticks(x)
        ax.set_xticklabels(bd["label"], fontsize=8.5)
        ax.set_ylabel("Median time (ms)")
        ax.set_title(f"A2 Time Breakdown ({main_ds})")
        ax.legend()
        fig.tight_layout()
        fig.savefig(FIG_DIR / "a2_time_breakdown.png")
        plt.close(fig)

    print("Exported summary_a2.csv, a2_speedup_efficiency.png & a2_time_breakdown.png")


def plot_chunk_sensitivity() -> None:
    path = STATS_DIR / "chunk_sensitivity.csv"
    if not path.exists():
        return
    df = pd.read_csv(path)
    med = df.groupby(["method", "chunk_mb"])["t_total_ms"].median().reset_index()
    fig, ax = plt.subplots(figsize=(7.5, 4.3))
    for m, mk in (("dynamic", "o"), ("guided", "s")):
        sub = med[med["method"] == m].sort_values("chunk_mb")
        ax.plot(sub["chunk_mb"].astype(str), sub["t_total_ms"], marker=mk, linewidth=2, label=m)
    ax.set_title("Chunk Size Sensitivity (100pct, 6 threads, mmap)")
    ax.set_xlabel("Chunk size (MB)")
    ax.set_ylabel("Median total time (ms)")
    ax.legend()
    fig.tight_layout()
    fig.savefig(FIG_DIR / "a2_chunk_sensitivity.png")
    plt.close(fig)
    print("Exported a2_chunk_sensitivity.png")


def plot_log_insights() -> None:
    ins_dir = STATS_DIR / "full_result"
    topk_path = ins_dir / "topk_events.csv"
    win_path = ins_dir / "time_windows.csv"
    if not topk_path.exists() or not win_path.exists():
        return
    topk = pd.read_csv(topk_path).sort_values("Count", ascending=True)
    win = pd.read_csv(win_path)

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 4.6))
    ax1.barh(topk["EventId"], topk["Count"] / 1e6, color="#4C78A8")
    ax1.set_title("Top-10 EventId")
    ax1.set_xlabel("Count (millions)")

    ax2.plot(win["BucketId"], win["TotalEvents"] / 1e3, color="#F58518", linewidth=2, marker="o", markersize=3)
    ax2.fill_between(win["BucketId"], win["TotalEvents"] / 1e3, alpha=0.2, color="#F58518")
    ax2.set_title("Hourly Event Traffic (W = 3600s)")
    ax2.set_xlabel("Window index")
    ax2.set_ylabel("Events (thousands)")

    fig.tight_layout()
    fig.savefig(FIG_DIR / "a2_log_insights.png")
    plt.close(fig)
    print("Exported a2_log_insights.png")


def plot_scaling_by_size() -> None:
    sum_path = STATS_DIR / "summary_a2.csv"
    raw_path = RAW_DIR / "bench_a2.csv"
    if not sum_path.exists() or not raw_path.exists():
        return
    summary = pd.read_csv(sum_path)
    raw = pd.read_csv(raw_path)
    bytes_map = raw.groupby("dataset")["bytes"].first().to_dict()

    order = [d for d in ("10pct", "50pct", "100pct") if d in summary["dataset"].unique()]
    if not order:
        return
    colors = {"10pct": "#72B7B2", "50pct": "#F58518", "100pct": "#4C78A8"}

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 4.6))
    threads_all = sorted(summary[summary["method"] != "sequential"]["threads"].unique())
    ax1.plot(threads_all, threads_all, "k--", alpha=0.45, label="Ideal (Sp = p)")

    for ds in order:
        col = colors.get(ds, "#333333")
        ds_bytes = bytes_map.get(ds, 0)
        for method, io_mode, ls, mk, tag in (
            ("static", "stream", "-", "o", "static stream"),
            ("sharded", "mmap", "--", "s", "sharded mmap"),
        ):
            sub = summary[
                (summary["dataset"] == ds) & (summary["method"] == method) & (summary["io"] == io_mode)
            ].sort_values("threads")
            if sub.empty:
                continue
            tp_mbs = ds_bytes / (sub["median_total_ms"] / 1000.0) / (1024 * 1024)
            lbl = f"{ds} - {tag}"
            ax1.plot(sub["threads"], sub["speedup_total"], linestyle=ls, marker=mk, linewidth=1.8, color=col, label=lbl)
            ax2.plot(sub["threads"], tp_mbs, linestyle=ls, marker=mk, linewidth=1.8, color=col, label=lbl)

    ax1.set_title("A2 Scaling by Dataset Size - Speedup")
    ax1.set_xlabel("Threads")
    ax1.set_ylabel("Speedup (matching seq / Tp)")
    ax1.set_xticks(threads_all)
    ax1.legend(fontsize=7.5)

    ax2.set_title("A2 Scaling by Dataset Size - Throughput")
    ax2.set_xlabel("Threads")
    ax2.set_ylabel("Throughput (MiB/s)")
    ax2.set_xticks(threads_all)
    ax2.legend(fontsize=7.5)

    fig.tight_layout()
    fig.savefig(FIG_DIR / "a2_scaling_by_size.png")
    plt.close(fig)
    print("Exported a2_scaling_by_size.png")


def plot_io_sharded_query() -> None:
    sum_path = STATS_DIR / "summary_a2.csv"
    q_path = STATS_DIR / "query_bench.csv"
    if not sum_path.exists() or not q_path.exists():
        return
    summary = pd.read_csv(sum_path)
    qdf = pd.read_csv(q_path)

    rows = []
    for method, io_mode, lbl in (
        ("static", "stream", "static\nstream"),
        ("static", "mmap", "static\nmmap"),
        ("sharded", "stream", "sharded\nstream"),
        ("sharded", "mmap", "sharded\nmmap"),
    ):
        r = summary[
            (summary["dataset"] == "100pct") & (summary["method"] == method)
            & (summary["io"] == io_mode) & (summary["threads"] == 12)
        ]
        if not r.empty:
            d = r.iloc[0].to_dict()
            d["label"] = lbl
            rows.append(d)

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12.2, 4.6))
    if rows:
        bd = pd.DataFrame(rows)
        x = np.arange(len(bd))
        b1 = bd["t_io_ms"].values
        b2 = bd["t_compute_ms"].values
        b3 = bd["t_merge_ms"].values
        b4 = bd["t_topk_ms"].values
        b5 = np.maximum(0.0, bd["median_total_ms"].values - (b1 + b2 + b3 + b4))
        ax1.bar(x, b1, label="I/O", color="#4C78A8")
        ax1.bar(x, b2, bottom=b1, label="Compute (+flush)", color="#F58518")
        ax1.bar(x, b3, bottom=b1 + b2, label="Merge", color="#E45756")
        ax1.bar(x, b4, bottom=b1 + b2 + b3, label="Rollup / Top-k", color="#72B7B2")
        ax1.bar(x, b5, bottom=b1 + b2 + b3 + b4, label="Other (unmap/free)", color="#BAB0AC")
        ymax = bd["median_total_ms"].max()
        for i, tot in enumerate(bd["median_total_ms"].values):
            ax1.text(i, tot + ymax * 0.018, f"{tot:.0f} ms", ha="center", va="bottom", fontsize=8.5)
        ax1.set_ylim(0, ymax * 1.28)
        ax1.set_xticks(x)
        ax1.set_xticklabels(bd["label"], fontsize=8.5)
        ax1.set_ylabel("Median time (ms)")
        ax1.set_title("100pct (12t): stream vs mmap & LocalMap vs Sharded")
        ax1.legend(fontsize=7.3, ncol=3, loc="upper left")

    qmed = qdf.groupby(["method", "io", "threads"])["t_total_ms"].median().reset_index()
    q_order = [
        ("sequential", "stream", 1, "seq\nstream\n(1t)"),
        ("sequential", "mmap", 1, "seq\nmmap\n(1t)"),
        ("static", "stream", 6, "static\nstream\n(6t)"),
        ("static", "mmap", 6, "static\nmmap\n(6t)"),
        ("sharded", "stream", 6, "sharded\nstream\n(6t)"),
        ("sharded", "mmap", 6, "sharded\nmmap\n(6t)"),
    ]
    q_vals, q_labels, q_cols = [], [], []
    col_map = {"sequential": "#8C8C8C", "static": "#4C78A8", "sharded": "#E45756"}
    for method, io_mode, t, lbl in q_order:
        r = qmed[(qmed["method"] == method) & (qmed["io"] == io_mode) & (qmed["threads"] == t)]
        if not r.empty:
            q_vals.append(float(r["t_total_ms"].iloc[0]))
            q_labels.append(lbl)
            q_cols.append(col_map.get(method, "#4C78A8"))
    if q_vals:
        xq = np.arange(len(q_vals))
        ax2.bar(xq, q_vals, color=q_cols, width=0.62)
        qmax = max(q_vals)
        for i, v in enumerate(q_vals):
            ax2.text(i, v + qmax * 0.02, f"{v:.1f}", ha="center", va="bottom", fontsize=8.5)
        ax2.set_ylim(0, qmax * 1.15)
        ax2.set_xticks(xq)
        ax2.set_xticklabels(q_labels, fontsize=8)
        ax2.set_ylabel("Median total time (ms)")
        ax2.set_title("3h Binary Search Query (690,750 lines, 6.15% file)")

    fig.tight_layout()
    fig.savefig(FIG_DIR / "a2_io_sharded_query.png")
    plt.close(fig)
    print("Exported a2_io_sharded_query.png")


def main() -> None:
    STATS_DIR.mkdir(parents=True, exist_ok=True)
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    summarize_and_plot_a1()
    summarize_and_plot_a2()
    plot_chunk_sensitivity()
    plot_log_insights()
    plot_scaling_by_size()
    plot_io_sharded_query()
    print("PLOT COMPLETE")


if __name__ == "__main__":
    main()
