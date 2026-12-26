"""Sinh 3 biểu đồ phân tích Tuần 4 (300 DPI) từ kết quả Athena Benchmark và dữ liệu 31 ngày NYC Taxi."""

from __future__ import annotations

import argparse
import csv
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

SCENARIOS = [
    ("Q00a", "CSV\nFull Scan", "CSV Full Scan"),
    ("Q00b", "Parquet NONE\nFull Scan", "Parquet NONE Full Scan"),
    ("Q00c", "Parquet SNAPPY\nFull Scan", "Parquet SNAPPY Full Scan"),
    ("Q00d", "CSV\n1-Day", "CSV 1-Day Partition"),
    ("Q00e", "Parquet NONE\n1-Day", "Parquet NONE 1-Day Partition"),
    ("Q00f", "Parquet SNAPPY\n1-Day", "Parquet SNAPPY 1-Day Partition"),
]

ANOMALY_DAYS = {"2025-01-20", "2025-01-30", "2025-01-31"}
HOLDOUT_DAYS = {"2025-01-30", "2025-01-31"}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Sinh biểu đồ PNG 300 DPI cho Báo cáo Tuần 4 / Final Report.")
    parser.add_argument(
        "--benchmark-csv",
        default="evidence/week4/benchmark_results_31days.csv",
        help="File CSV kết quả benchmark Athena (hỗ trợ cả bản Week 2 và Week 4 31 ngày).",
    )
    parser.add_argument(
        "--daily-kpi-csv",
        default="",
        help="File CSV xuất từ Q01_daily_kpi_trend_31d (tùy chọn; bỏ trống sẽ tổng hợp trực tiếp từ data_local).",
    )
    parser.add_argument(
        "--data-local-dir",
        default="data_local",
        help="Thư mục data_local chứa raw/trips và incremental_staging để tính KPI 31 ngày khi không truyền --daily-kpi-csv.",
    )
    parser.add_argument("--storage-csv-mib", type=float, default=351.46, help="Dung lượng S3 lớp Raw CSV (MiB).")
    parser.add_argument("--storage-none-mib", type=float, default=99.80, help="Dung lượng S3 lớp Parquet NONE (MiB).")
    parser.add_argument("--storage-snappy-mib", type=float, default=74.70, help="Dung lượng S3 lớp Parquet SNAPPY (MiB).")
    parser.add_argument("--storage-note", default="31 ngày", help="Nhãn chú thích số ngày cho biểu đồ lưu trữ S3.")
    parser.add_argument("--output-dir", default="evidence/week4", help="Thư mục xuất biểu đồ PNG.")
    return parser.parse_args()


def load_benchmark_rows(csv_path: Path) -> tuple[dict[str, dict[str, str]], list[dict[str, str]]]:
    if not csv_path.is_file():
        raise FileNotFoundError(f"Không tìm thấy file benchmark CSV: {csv_path}")
    with csv_path.open("r", encoding="utf-8", newline="") as fh:
        all_rows = list(csv.DictReader(fh))

    matched: dict[str, dict[str, str]] = {}
    for prefix, _, _ in SCENARIOS:
        for row in all_rows:
            if row["query_name"].startswith(f"{prefix}_"):
                matched[prefix] = row
                break
        if prefix not in matched:
            raise KeyError(f"Thiếu truy vấn {prefix}_* trong {csv_path}")
    return matched, all_rows


def load_daily_kpi(daily_kpi_csv: str, data_local_dir: Path) -> pd.DataFrame:
    if daily_kpi_csv:
        kpi_path = Path(daily_kpi_csv)
        if not kpi_path.is_file():
            raise FileNotFoundError(f"Không tìm thấy file daily KPI CSV: {kpi_path}")
        df = pd.read_csv(kpi_path)
        return df.sort_values("dt").reset_index(drop=True)

    csv_files: list[tuple[str, Path]] = []
    for sub in ("raw/trips", "incremental_staging"):
        base = data_local_dir / sub
        if base.is_dir():
            for dt_dir in sorted(base.glob("dt=*")):
                trips_file = dt_dir / "trips.csv"
                if trips_file.is_file():
                    csv_files.append((dt_dir.name.replace("dt=", ""), trips_file))

    if not csv_files:
        raise FileNotFoundError(f"Không tìm thấy các thư mục dt=*/trips.csv trong {data_local_dir}")

    records = []
    for dt_str, path in sorted(csv_files, key=lambda item: item[0]):
        day_df = pd.read_csv(path, usecols=["total_amount", "trip_distance", "fare_amount"])
        anomaly_mask = (
            (day_df["fare_amount"] < 0)
            | (day_df["total_amount"] < 0)
            | (day_df["trip_distance"] <= 0)
        )
        records.append(
            {
                "dt": dt_str,
                "trips": int(len(day_df)),
                "total_revenue_usd": round(float(day_df["total_amount"].sum()), 2),
                "anomaly_pct": round(100.0 * float(anomaly_mask.mean()), 2),
            }
        )
    return pd.DataFrame(records).sort_values("dt").reset_index(drop=True)


def plot_storage_and_scan(
    matched: dict[str, dict[str, str]],
    storage_sizes: tuple[float, float, float],
    storage_note: str,
    out_path: Path,
) -> None:
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.5, 5.2), dpi=300)
    fig.patch.set_facecolor("white")

    # Panel 1: S3 Storage Comparison
    storage_labels = ["Raw CSV\n(raw/trips/)", "Parquet NONE\n(processed/)", "Parquet SNAPPY\n(processed/)"]
    storage_vals = list(storage_sizes)
    storage_colors = ["#D95F02", "#386CB0", "#1B9E77"]
    bars1 = ax1.bar(storage_labels, storage_vals, color=storage_colors, width=0.55, edgecolor="#222222", linewidth=0.7)
    ax1.set_title(f"Dung lượng lưu trữ S3 ({storage_note})", fontsize=12, fontweight="bold", pad=12)
    ax1.set_ylabel("Dung lượng (MiB)", fontsize=10)
    ax1.grid(axis="y", linestyle="--", alpha=0.4)
    ax1.set_axisbelow(True)
    ax1.set_ylim(0, max(storage_vals) * 1.22)

    base_storage = storage_vals[0]
    for idx, (bar, val) in enumerate(zip(bars1, storage_vals)):
        pct = (1.0 - val / base_storage) * 100.0
        label = f"{val:.2f} MiB" if idx == 0 else f"{val:.2f} MiB\n(-{pct:.1f}%)"
        ax1.text(bar.get_x() + bar.get_width() / 2, val + max(storage_vals) * 0.025, label, ha="center", va="bottom", fontsize=9, fontweight="bold")

    # Panel 2: Athena Data Scanned Comparison
    scan_labels = [short for _, short, _ in SCENARIOS]
    scan_vals = [float(matched[prefix]["scanned_mib"]) for prefix, _, _ in SCENARIOS]
    scan_colors = ["#D95F02", "#386CB0", "#1B9E77", "#FDAE6B", "#9ECAE1", "#66C2A4"]
    bars2 = ax2.bar(scan_labels, scan_vals, color=scan_colors, width=0.6, edgecolor="#222222", linewidth=0.7)
    ax2.set_title("Dữ liệu quét Amazon Athena (CSV vs Parquet)", fontsize=12, fontweight="bold", pad=12)
    ax2.set_ylabel("Data Scanned (MiB)", fontsize=10)
    ax2.grid(axis="y", linestyle="--", alpha=0.4)
    ax2.set_axisbelow(True)
    ax2.tick_params(axis="x", labelsize=8.5)
    ax2.set_ylim(0, max(scan_vals) * 1.22)

    base_scan = scan_vals[0]
    for idx, (bar, val) in enumerate(zip(bars2, scan_vals)):
        pct = (1.0 - val / base_scan) * 100.0
        label = f"{val:.2f}" if idx == 0 else f"{val:.2f}\n(-{pct:.1f}%)"
        ax2.text(bar.get_x() + bar.get_width() / 2, val + max(scan_vals) * 0.02, label, ha="center", va="bottom", fontsize=8, fontweight="bold")

    fig.tight_layout(pad=2.0)
    fig.savefig(out_path, dpi=300, bbox_inches="tight")
    plt.close(fig)


def plot_cost_and_latency(matched: dict[str, dict[str, str]], out_path: Path) -> None:
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.5, 5.2), dpi=300)
    fig.patch.set_facecolor("white")

    labels = [short for _, short, _ in SCENARIOS]
    exec_ms = [int(matched[prefix]["engine_exec_ms"]) for prefix, _, _ in SCENARIOS]
    scanned_mib = [float(matched[prefix]["scanned_mib"]) for prefix, _, _ in SCENARIOS]
    billed_mib = [float(matched[prefix]["billed_mib"]) for prefix, _, _ in SCENARIOS]
    costs_usd = [float(matched[prefix]["est_cost_usd"]) for prefix, _, _ in SCENARIOS]

    # Panel 1: Execution Time
    colors = ["#D95F02", "#386CB0", "#1B9E77", "#FDAE6B", "#9ECAE1", "#66C2A4"]
    bars1 = ax1.bar(labels, exec_ms, color=colors, width=0.58, edgecolor="#222222", linewidth=0.7)
    ax1.set_title("Thời gian thực thi Engine Athena (ms)", fontsize=12, fontweight="bold", pad=12)
    ax1.set_ylabel("Engine Execution Time (ms)", fontsize=10)
    ax1.grid(axis="y", linestyle="--", alpha=0.4)
    ax1.set_axisbelow(True)
    ax1.tick_params(axis="x", labelsize=8.5)
    ax1.set_ylim(0, max(exec_ms) * 1.2)
    for bar, val in zip(bars1, exec_ms):
        ax1.text(bar.get_x() + bar.get_width() / 2, val + max(exec_ms) * 0.025, f"{val:,} ms", ha="center", va="bottom", fontsize=8.5, fontweight="bold")

    # Panel 2: Scanned vs Billed (log scale to clearly show 10 MB Athena minimum billing floor)
    x = range(len(labels))
    width = 0.36
    ax2.bar([i - width / 2 for i in x], scanned_mib, width=width, label="Scanned (MiB)", color="#386CB0", edgecolor="#222222", linewidth=0.6)
    ax2.bar([i + width / 2 for i in x], billed_mib, width=width, label="Billed (MiB, min 10 MB)", color="#E6AB02", edgecolor="#222222", linewidth=0.6)
    ax2.axhline(10.0, color="#D95F02", linestyle="--", linewidth=1.2, label="Sàn tính phí Athena (10 MiB)")
    ax2.set_yscale("log")
    ax2.set_xticks(list(x))
    ax2.set_xticklabels(labels, fontsize=8.5)
    ax2.set_ylabel("MiB (thang log)", fontsize=10)
    ax2.set_title("Scanned vs Billed & Chi phí truy vấn (USD)", fontsize=12, fontweight="bold", pad=12)
    ax2.grid(axis="y", linestyle="--", alpha=0.4)
    ax2.set_axisbelow(True)
    ax2.legend(fontsize=8.5, loc="upper right")
    ax2.set_ylim(0.2, max(billed_mib) * 3.5)

    for i, (b_val, c_val) in enumerate(zip(billed_mib, costs_usd)):
        ax2.text(i, max(b_val, scanned_mib[i]) * 1.25, f"${c_val:.6f}", ha="center", va="bottom", fontsize=7.5, fontweight="bold", color="#222222")

    fig.tight_layout(pad=2.0)
    fig.savefig(out_path, dpi=300, bbox_inches="tight")
    plt.close(fig)


def plot_daily_trend(daily_df: pd.DataFrame, out_path: Path) -> None:
    fig, ax1 = plt.subplots(figsize=(13.5, 5.4), dpi=300)
    fig.patch.set_facecolor("white")

    days = daily_df["dt"].str.slice(5)  # MM-DD
    trips_k = daily_df["trips"] / 1000.0
    rev_m = daily_df["total_revenue_usd"] / 1_000_000.0

    bar_colors = [
        "#E7298A" if dt in HOLDOUT_DAYS else "#4C78A8"
        for dt in daily_df["dt"]
    ]
    bars = ax1.bar(days, trips_k, color=bar_colors, alpha=0.85, edgecolor="#222222", linewidth=0.5)
    ax1.set_xlabel("Ngày (Tháng 01/2025 — Hồng: 2 ngày holdout nạp tự động Tuần 3)", fontsize=10)
    ax1.set_ylabel("Số chuyến xe (nghìn chuyến)", fontsize=10, color="#2B4C7E")
    ax1.tick_params(axis="x", rotation=55, labelsize=8.5)
    ax1.grid(axis="y", linestyle="--", alpha=0.35)
    ax1.set_axisbelow(True)
    ax1.set_ylim(0, max(trips_k) * 1.32)

    ax2 = ax1.twinx()
    ax2.plot(days, rev_m, color="#D95F02", marker="o", linewidth=2.0, markersize=4.5, label="Tổng doanh thu (triệu USD)")
    ax2.set_ylabel("Tổng doanh thu (triệu USD)", fontsize=10, color="#D95F02")
    ax2.set_ylim(0, max(rev_m) * 1.32)

    offsets = {
        "2025-01-20": (0.0, 52.0),
        "2025-01-30": (-2.4, 22.0),
        "2025-01-31": (0.1, 24.0),
    }
    for idx, row in daily_df.iterrows():
        if row["dt"] in ANOMALY_DAYS:
            val_k = row["trips"] / 1000.0
            dx, dy = offsets.get(row["dt"], (0.0, 14.0))
            note = f"DQ {row['anomaly_pct']:.1f}%" if "anomaly_pct" in row else "Holdout/DQ"
            ax1.annotate(
                note,
                xy=(idx, val_k),
                xytext=(idx + dx, val_k + dy),
                ha="center",
                fontsize=8.0,
                fontweight="bold",
                color="#B2182B",
                bbox={"boxstyle": "round,pad=0.22", "facecolor": "#FFF5F5", "edgecolor": "#B2182B", "lw": 0.7},
                arrowprops={"arrowstyle": "->", "color": "#B2182B", "lw": 1.0},
            )

    total_trips = int(daily_df["trips"].sum())
    total_rev = float(daily_df["total_revenue_usd"].sum())
    ax1.set_title(
        f"Xu hướng 31 ngày NYC Yellow Taxi (01/2025) — Tổng {total_trips:,} chuyến · ${total_rev / 1_000_000:.2f}M doanh thu",
        fontsize=12,
        fontweight="bold",
        pad=14,
    )

    from matplotlib.patches import Patch
    handles = [
        Patch(facecolor="#4C78A8", edgecolor="#222222", label="29 ngày nạp ban đầu (Tuần 2)"),
        Patch(facecolor="#E7298A", edgecolor="#222222", label="2 ngày holdout tự động (Tuần 3)"),
        plt.Line2D([0], [0], color="#D95F02", marker="o", lw=2, label="Doanh thu ngày (triệu USD)"),
    ]
    ax1.legend(handles=handles, loc="upper left", fontsize=8.8, frameon=True)

    fig.tight_layout()
    fig.savefig(out_path, dpi=300, bbox_inches="tight")
    plt.close(fig)


def print_summary_table(matched: dict[str, dict[str, str]], all_rows: list[dict[str, str]]) -> None:
    base_scan = float(matched["Q00a"]["scanned_mib"])
    base_cost = float(matched["Q00a"]["est_cost_usd"])
    print("\n| Query | Kịch bản | Scanned (MiB) | Billed (MiB) | Giảm quét | Exec (ms) | Chi phí (USD) | Giảm chi phí |")
    print("| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |")
    for prefix, _, full_label in SCENARIOS:
        row = matched[prefix]
        s_mib = float(row["scanned_mib"])
        b_mib = float(row["billed_mib"])
        ms = int(row["engine_exec_ms"])
        cost = float(row["est_cost_usd"])
        s_delta = (1.0 - s_mib / base_scan) * 100.0
        c_delta = (1.0 - cost / base_cost) * 100.0
        print(
            f"| `{row['query_name']}` | {full_label} | `{s_mib:.3f}` | `{b_mib:.2f}` | "
            f"`-{s_delta:.2f}%` | `{ms:,}` | `${cost:.6f}` | `-{c_delta:.2f}%` |"
        )
    total_usd = sum(float(r["est_cost_usd"]) for r in all_rows)
    print(f"\nTổng chi phí ước tính ({len(all_rows)} truy vấn): ${total_usd:.6f}")


def main() -> None:
    args = parse_args()
    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    matched, all_rows = load_benchmark_rows(Path(args.benchmark_csv))
    daily_df = load_daily_kpi(args.daily_kpi_csv, Path(args.data_local_dir))

    chart1 = out_dir / "chart_01_storage_and_scan_comparison.png"
    chart2 = out_dir / "chart_02_cost_and_latency_comparison.png"
    chart3 = out_dir / "chart_03_daily_trips_revenue_31days.png"

    plot_storage_and_scan(
        matched,
        (args.storage_csv_mib, args.storage_none_mib, args.storage_snappy_mib),
        args.storage_note,
        chart1,
    )
    plot_cost_and_latency(matched, chart2)
    plot_daily_trend(daily_df, chart3)

    print(f"Đã xuất 3 biểu đồ PNG (300 DPI) tại: {out_dir}")
    print(f"  - {chart1.name}")
    print(f"  - {chart2.name}")
    print(f"  - {chart3.name}")
    print(f"Tổng kiểm tra dữ liệu 31 ngày: {len(daily_df)} ngày, {int(daily_df['trips'].sum()):,} dòng")
    print_summary_table(matched, all_rows)


if __name__ == "__main__":
    main()
