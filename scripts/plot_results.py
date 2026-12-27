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
    "font.family": "DejaVu Sans",
    "font.size": 10,
    "axes.grid": True,
    "grid.alpha": 0.3,
})

METHOD_ORDER = {"sequential": 0, "static": 1, "dynamic": 2, "guided": 3}
DATASET_ORDER = {"10pct": 0, "50pct": 1, "100pct": 2}


def summarize_and_plot_a1() -> None:
    csv_path = RAW_DIR / "bench_a1.csv"
    if not csv_path.exists():
        return
    df = pd.read_csv(csv_path)
    grp = df.groupby(["N", "method", "threads"])["time_ms"]
    summary = grp.agg(
        runs="count",
        median_ms="median",
        mean_ms="mean",
        min_ms="min",
        max_ms="max",
        std_ms="std",
    ).reset_index()
    q1 = grp.quantile(0.25).reset_index(name="q1_ms")
    q3 = grp.quantile(0.75).reset_index(name="q3_ms")
    summary = summary.merge(q1, on=["N", "method", "threads"]).merge(q3, on=["N", "method", "threads"])
    summary["iqr_ms"] = summary["q3_ms"] - summary["q1_ms"]

    t1_map = summary[summary["method"] == "sequential"].set_index("N")["median_ms"].to_dict()
    summary["t1_ms"] = summary["N"].map(t1_map)
    summary["speedup"] = summary["t1_ms"] / summary["median_ms"]
    summary["efficiency"] = summary["speedup"] / summary["threads"]
    summary["cost_ms"] = summary["threads"] * summary["median_ms"]
    summary.to_csv(STATS_DIR / "summary_a1.csv", index=False)

    max_n = summary["N"].max()
    sub = summary[(summary["N"] == max_n) & (summary["method"].isin(["reduction", "local_sum"]))]
    if sub.empty:
        return

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.4))
    threads = sorted(sub["threads"].unique())
    ax1.plot(threads, threads, "k--", label="Ideal (Sp = p)", alpha=0.55)
    for m, mk in (("reduction", "o"), ("local_sum", "s")):
        ms = sub[sub["method"] == m].sort_values("threads")
        ax1.plot(ms["threads"], ms["speedup"], marker=mk, linewidth=2, label=m)
        ax2.plot(ms["threads"], ms["efficiency"], marker=mk, linewidth=2, label=m)

    ax1.set_title(f"Bài A1: Speedup (N = {max_n:,})")
    ax1.set_xlabel("Số luồng (threads)")
    ax1.set_ylabel("Speedup (T1 / Tp)")
    ax1.set_xticks(threads)
    ax1.legend()

    ax2.axhline(1.0, color="k", linestyle="--", alpha=0.55, label="Ideal (Ep = 1,0)")
    ax2.set_title(f"Bài A1: Efficiency (N = {max_n:,})")
    ax2.set_xlabel("Số luồng (threads)")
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
    bytes_map = df.groupby("dataset")["bytes"].first().to_dict()

    grp = df.groupby(["dataset", "method", "threads"])
    summary = grp["t_total_ms"].agg(
        runs="count",
        min_total_ms="min",
        max_total_ms="max",
        mean_total_ms="mean",
        median_total_ms="median",
        std_total_ms="std",
    ).reset_index()
    q1 = grp["t_total_ms"].quantile(0.25).reset_index(name="q1_total_ms")
    q3 = grp["t_total_ms"].quantile(0.75).reset_index(name="q3_total_ms")
    med_parts = grp[["t_io_ms", "t_compute_ms", "t_merge_ms", "t_topk_ms", "compute_merge_ms"]].median().reset_index()
    summary = (
        summary.merge(q1, on=["dataset", "method", "threads"])
        .merge(q3, on=["dataset", "method", "threads"])
        .merge(med_parts, on=["dataset", "method", "threads"])
    )
    summary["iqr_total_ms"] = summary["q3_total_ms"] - summary["q1_total_ms"]

    seq = summary[summary["method"] == "sequential"]
    t1_total = seq.set_index("dataset")["median_total_ms"].to_dict()
    t1_comp = seq.set_index("dataset")["compute_merge_ms"].to_dict()

    summary["speedup_total"] = summary["dataset"].map(t1_total) / summary["median_total_ms"]
    summary["efficiency_total"] = summary["speedup_total"] / summary["threads"]
    summary["cost_ms"] = summary["threads"] * summary["median_total_ms"]
    summary["speedup_compute"] = summary["dataset"].map(t1_comp) / summary["compute_merge_ms"]
    summary["efficiency_compute"] = summary["speedup_compute"] / summary["threads"]
    summary["size_mib"] = summary["dataset"].map(bytes_map) / (1024.0 * 1024.0)
    summary["throughput_mibs"] = summary["size_mib"] / (summary["median_total_ms"] / 1000.0)
    summary.to_csv(STATS_DIR / "summary_a2.csv", index=False)

    full_tbl = summary[summary["dataset"] == "100pct"].copy()
    if not full_tbl.empty:
        full_tbl["_m"] = full_tbl["method"].map(METHOD_ORDER).fillna(99)
        full_tbl = full_tbl.sort_values(["_m", "threads"]).drop(columns=["_m"])
        full_out = pd.DataFrame({
            "method": full_tbl["method"],
            "threads": full_tbl["threads"],
            "runs": full_tbl["runs"],
            "min_ms": full_tbl["min_total_ms"].round(3),
            "max_ms": full_tbl["max_total_ms"].round(3),
            "mean_ms": full_tbl["mean_total_ms"].round(3),
            "median_ms": full_tbl["median_total_ms"].round(3),
            "std_ms": full_tbl["std_total_ms"].round(3),
            "iqr_ms": full_tbl["iqr_total_ms"].round(3),
            "speedup": full_tbl["speedup_total"].round(3),
            "efficiency": full_tbl["efficiency_total"].round(3),
            "cost_ms": full_tbl["cost_ms"].round(3),
        })
        full_out.to_csv(STATS_DIR / "table_full_1_5gb.csv", index=False)

    scale_tbl = summary.copy()
    scale_tbl["_d"] = scale_tbl["dataset"].map(DATASET_ORDER).fillna(99)
    scale_tbl["_m"] = scale_tbl["method"].map(METHOD_ORDER).fillna(99)
    scale_tbl = scale_tbl.sort_values(["_d", "_m", "threads"]).drop(columns=["_d", "_m"])
    scale_out = pd.DataFrame({
        "dataset": scale_tbl["dataset"],
        "size_mib": scale_tbl["size_mib"].round(2),
        "method": scale_tbl["method"],
        "threads": scale_tbl["threads"],
        "median_ms": scale_tbl["median_total_ms"].round(3),
        "speedup": scale_tbl["speedup_total"].round(3),
        "efficiency": scale_tbl["efficiency_total"].round(3),
        "cost_ms": scale_tbl["cost_ms"].round(3),
        "throughput_mibs": scale_tbl["throughput_mibs"].round(2),
    })
    scale_out.to_csv(STATS_DIR / "table_scaling_cost_efficiency.csv", index=False)

    order = [d for d in ("10pct", "50pct", "100pct") if d in summary["dataset"].unique()]
    main_ds = order[-1]
    ds_label = {"10pct": "10%", "50pct": "50%", "100pct": "100% (1,5 GB)"}.get(main_ds, main_ds)
    sub = summary[(summary["dataset"] == main_ds) & (summary["method"] != "sequential")]
    if sub.empty:
        return

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.4, 4.5))
    threads = sorted(sub["threads"].unique())
    ax1.plot(threads, threads, "k--", label="Ideal (Sp = p)", alpha=0.5)
    for m, col in (("static", "#4C78A8"), ("dynamic", "#F58518"), ("guided", "#54A24B")):
        ms = sub[sub["method"] == m].sort_values("threads")
        if ms.empty:
            continue
        ax1.plot(ms["threads"], ms["speedup_total"], marker="o", linewidth=2.2, color=col, label=m)
        ax2.plot(ms["threads"], ms["efficiency_total"], marker="o", linewidth=2.2, color=col, label=m)

    ax1.set_title(f"Speedup trên tập {ds_label}")
    ax1.set_xlabel("Số luồng (threads)")
    ax1.set_ylabel("Speedup (T1 / Tp)")
    ax1.set_xticks(threads)
    ax1.legend()

    ax2.axhline(1.0, color="k", linestyle="--", alpha=0.5, label="Ideal (Ep = 1,0)")
    ax2.set_title(f"Efficiency trên tập {ds_label}")
    ax2.set_xlabel("Số luồng (threads)")
    ax2.set_ylabel("Efficiency (Sp / p)")
    ax2.set_xticks(threads)
    ax2.set_ylim(0, 1.15)
    ax2.legend()

    fig.tight_layout()
    fig.savefig(FIG_DIR / "a2_speedup_efficiency.png")
    plt.close(fig)

    rows = []
    def pick(method: str, t: int, label: str) -> None:
        r = summary[
            (summary["dataset"] == main_ds) & (summary["method"] == method) & (summary["threads"] == t)
        ]
        if not r.empty:
            d = r.iloc[0].to_dict()
            d["label"] = label
            rows.append(d)

    pick("sequential", 1, "Tuần tự\n(1t)")
    for t in (2, 4, 6, 12):
        pick("static", t, f"static\n({t}t)")

    if rows:
        bd = pd.DataFrame(rows)
        fig, ax = plt.subplots(figsize=(8.8, 4.7))
        x = np.arange(len(bd))
        b1 = bd["t_io_ms"].values
        b2 = bd["t_compute_ms"].values
        b3 = bd["t_merge_ms"].values
        b4 = bd["t_topk_ms"].values
        ax.bar(x, b1, width=0.58, label="I/O", color="#4C78A8")
        ax.bar(x, b2, width=0.58, bottom=b1, label="Compute", color="#F58518")
        ax.bar(x, b3, width=0.58, bottom=b1 + b2, label="Merge", color="#E45756")
        ax.bar(x, b4, width=0.58, bottom=b1 + b2 + b3, label="Top-k", color="#72B7B2")
        ymax = bd["median_total_ms"].max()
        for i, tot in enumerate(bd["median_total_ms"].values):
            ax.text(i, tot + ymax * 0.018, f"{tot:.0f} ms", ha="center", va="bottom", fontsize=9)
        ax.set_ylim(0, ymax * 1.15)
        ax.set_xticks(x)
        ax.set_xticklabels(bd["label"])
        ax.set_ylabel("Thời gian trung vị (ms)")
        ax.set_title(f"Time Breakdown trên tập {ds_label}")
        ax.legend()
        fig.tight_layout()
        fig.savefig(FIG_DIR / "a2_time_breakdown.png")
        plt.close(fig)

    print("Exported summary_a2.csv, table_full_1_5gb.csv, table_scaling_cost_efficiency.csv, a2_speedup_efficiency.png & a2_time_breakdown.png")


def plot_scaling_by_size() -> None:
    sum_path = STATS_DIR / "summary_a2.csv"
    if not sum_path.exists():
        return
    summary = pd.read_csv(sum_path)
    order = [d for d in ("10pct", "50pct", "100pct") if d in summary["dataset"].unique()]
    if not order:
        return
    colors = {"10pct": "#72B7B2", "50pct": "#F58518", "100pct": "#4C78A8"}
    labels = {"10pct": "10% (~150 MB)", "50pct": "50% (~748 MB)", "100pct": "100% (~1,5 GB)"}

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.4, 4.5))
    threads = sorted(summary[summary["method"] != "sequential"]["threads"].unique())
    ax1.plot(threads, threads, "k--", alpha=0.45, label="Ideal (Sp = p)")

    for ds in order:
        sub = summary[(summary["dataset"] == ds) & (summary["method"] == "static")].sort_values("threads")
        if sub.empty:
            continue
        ax1.plot(sub["threads"], sub["speedup_total"], marker="o", linewidth=2.2, color=colors[ds], label=labels[ds])
        ax2.plot(sub["threads"], sub["throughput_mibs"], marker="o", linewidth=2.2, color=colors[ds], label=labels[ds])

    ax1.set_title("Speedup theo kích thước dữ liệu (10%, 50%, 100%)")
    ax1.set_xlabel("Số luồng (threads)")
    ax1.set_ylabel("Speedup (T1 / Tp)")
    ax1.set_xticks(threads)
    ax1.legend()

    ax2.set_title("Throughput theo kích thước dữ liệu (MiB/s)")
    ax2.set_xlabel("Số luồng (threads)")
    ax2.set_ylabel("Throughput (MiB/s)")
    ax2.set_xticks(threads)
    ax2.legend()

    fig.tight_layout()
    fig.savefig(FIG_DIR / "a2_scaling_by_size.png")
    plt.close(fig)
    print("Exported a2_scaling_by_size.png")


def plot_chunk_sensitivity() -> None:
    path = STATS_DIR / "chunk_sensitivity.csv"
    if not path.exists():
        return
    df = pd.read_csv(path)
    med = df.groupby(["method", "chunk_mb"])["t_total_ms"].median().reset_index()
    fig, ax = plt.subplots(figsize=(7.6, 4.3))
    for m, mk in (("dynamic", "o"), ("guided", "s")):
        sub = med[med["method"] == m].sort_values("chunk_mb")
        ax.plot(sub["chunk_mb"].astype(str), sub["t_total_ms"], marker=mk, linewidth=2.2, label=m)
    ax.set_title("Chiến lược chia chunk trên tập 100% (6 luồng)")
    ax.set_xlabel("Kích thước chunk (MB)")
    ax.set_ylabel("Thời gian trung vị (ms)")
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

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.6, 4.5))
    ax1.barh(topk["EventId"], topk["Count"] / 1e6, color="#4C78A8")
    ax1.set_title("Top-10 EventId phổ biến nhất (1,5 GB)")
    ax1.set_xlabel("Số lượng (triệu dòng)")

    ax2.plot(win["BucketId"], win["TotalEvents"] / 1e3, color="#F58518", linewidth=2, marker="o", markersize=3)
    ax2.fill_between(win["BucketId"], win["TotalEvents"] / 1e3, alpha=0.2, color="#F58518")
    ax2.set_title("Số sự kiện theo từng giờ (W = 3600s)")
    ax2.set_xlabel("Chỉ số khung giờ")
    ax2.set_ylabel("Số sự kiện (nghìn dòng)")

    fig.tight_layout()
    fig.savefig(FIG_DIR / "a2_log_insights.png")
    plt.close(fig)
    print("Exported a2_log_insights.png")


def main() -> None:
    STATS_DIR.mkdir(parents=True, exist_ok=True)
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    summarize_and_plot_a1()
    summarize_and_plot_a2()
    plot_scaling_by_size()
    plot_chunk_sensitivity()
    plot_log_insights()
    print("PLOT COMPLETE")


if __name__ == "__main__":
    main()
