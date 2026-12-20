"""Generate Markdown cost comparison table (CSV vs Parquet) from Week 2 benchmark CSV."""

import argparse
import csv
from pathlib import Path

COMPARISON_IDS = [
    ("Q00a_csv_full_scan", "CSV Full Scan"),
    ("Q00b_parquet_uncomp_full_scan", "Parquet NONE Full Scan"),
    ("Q00c_parquet_snappy_full_scan", "Parquet SNAPPY Full Scan"),
    ("Q00d_csv_partition_1day", "CSV 1-Day Partition"),
    ("Q00e_parquet_uncomp_partition_1day", "Parquet NONE 1-Day Partition"),
    ("Q00f_parquet_snappy_partition_1day", "Parquet SNAPPY 1-Day Partition"),
]


def load_rows(csv_path: Path) -> dict[str, dict[str, str]]:
    with csv_path.open("r", encoding="utf-8", newline="") as fh:
        return {row["query_name"]: row for row in csv.DictReader(fh)}


def build_markdown(rows: dict[str, dict[str, str]]) -> str:
    baseline_mib = float(rows["Q00a_csv_full_scan"]["scanned_mib"])
    baseline_usd = float(rows["Q00a_csv_full_scan"]["est_cost_usd"])

    lines = [
        "| Query | Kịch bản | Scanned (`MiB`) | Billed (`MiB`, min `10`) | Giảm quét vs CSV full | Exec (`ms`) | Chi phí (`USD`) | Giảm chi phí vs CSV full |",
        "| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |",
    ]

    for query_id, label in COMPARISON_IDS:
        row = rows[query_id]
        scanned_mib = float(row["scanned_mib"])
        billed_mib = float(row["billed_mib"])
        exec_ms = int(row["engine_exec_ms"])
        cost_usd = float(row["est_cost_usd"])
        scan_delta = (1.0 - scanned_mib / baseline_mib) * 100.0
        cost_delta = (1.0 - cost_usd / baseline_usd) * 100.0

        lines.append(
            f"| `{query_id}` | {label} | `{scanned_mib:.3f}` | `{billed_mib:.2f}` | "
            f"`-{scan_delta:.2f}%` | `{exec_ms:,}` | `${cost_usd:.6f}` | `-{cost_delta:.2f}%` |"
        )

    total_usd = sum(float(r["est_cost_usd"]) for r in rows.values())
    lines.append("")
    lines.append(
        f"> Tổng chi phí ước tính cả `{len(rows)}` câu SQL trong `benchmark_results.csv`: "
        f"**`${total_usd:.6f}`** (đơn giá Athena `$5.00/TB`, tối thiểu `10 MB/query`)."
    )
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="Build CSV vs Parquet cost table from benchmark CSV.")
    parser.add_argument(
        "--input-csv",
        default="evidence/week2/benchmark_results.csv",
        help="Path to benchmark_results.csv",
    )
    args = parser.parse_args()

    csv_path = Path(args.input_csv)
    if not csv_path.is_file():
        raise FileNotFoundError(f"Benchmark CSV not found: {csv_path}")

    rows = load_rows(csv_path)
    print(build_markdown(rows))


if __name__ == "__main__":
    main()
