# Tách file Parquet NYC Yellow Taxi (1 tháng) thành các thư mục CSV theo ngày dt=YYYY-MM-DD

import argparse
import csv
import json
from pathlib import Path
import pandas as pd

INT_COLUMNS = [
    "VendorID",
    "passenger_count",
    "RatecodeID",
    "PULocationID",
    "DOLocationID",
    "payment_type",
]

MAX_BYTES = 5 * 1024 * 1024 * 1024  # Trần 5 GB của đề bài


def parse_args():
    parser = argparse.ArgumentParser(description="Chia dữ liệu NYC Yellow Taxi ra CSV theo từng ngày.")
    parser.add_argument("--input-parquet", required=True, help="File yellow_tripdata_YYYY-MM.parquet")
    parser.add_argument("--zones-csv", required=False, help="File taxi_zone_lookup.csv")
    parser.add_argument("--output-dir", default="data_local", help="Thư mục lưu kết quả trên máy")
    parser.add_argument("--holdout-days", type=int, default=2, help="Số ngày cuối giữ lại để test incremental")
    return parser.parse_args()


def clean_zones_csv(src_path: Path, dst_path: Path) -> int:
    # Bỏ dấu phẩy bên trong tên khu vực để Athena đọc CSV không bị lệch cột
    dst_path.parent.mkdir(parents=True, exist_ok=True)
    df_zones = pd.read_csv(src_path)
    for col in df_zones.select_dtypes(include=["object", "string"]).columns:
        df_zones[col] = (
            df_zones[col]
            .fillna("Unknown")
            .astype(str)
            .str.replace(",", " /", regex=False)
            .str.replace('"', "", regex=False)
            .str.strip()
        )
    if "LocationID" in df_zones.columns:
        df_zones["LocationID"] = pd.to_numeric(df_zones["LocationID"], errors="coerce").astype("Int64")
    df_zones.to_csv(dst_path, index=False, quoting=csv.QUOTE_NONE, escapechar="\\")
    return dst_path.stat().st_size


def main():
    args = parse_args()
    input_path = Path(args.input_parquet)
    output_root = Path(args.output_dir)

    if not input_path.exists():
        raise FileNotFoundError(f"Không tìm thấy file: {input_path}")

    df = pd.read_parquet(input_path)
    raw_rows = len(df)

    df["tpep_pickup_datetime"] = pd.to_datetime(df["tpep_pickup_datetime"], errors="coerce")
    df["tpep_dropoff_datetime"] = pd.to_datetime(df["tpep_dropoff_datetime"], errors="coerce")

    # Lọc đúng tháng chính của file (bỏ các dòng bị ghi nhầm sang tháng/năm khác)
    valid_ts = df["tpep_pickup_datetime"].notna()
    target_month = df.loc[valid_ts, "tpep_pickup_datetime"].dt.strftime("%Y-%m").mode().iloc[0]

    df_month = df.loc[df["tpep_pickup_datetime"].dt.strftime("%Y-%m") == target_month].copy()
    df_month["dt"] = df_month["tpep_pickup_datetime"].dt.strftime("%Y-%m-%d")

    # Dùng Int64 để cột số nguyên có NULL không bị xuất ra kiểu 1.0
    for col in INT_COLUMNS:
        if col in df_month.columns:
            df_month[col] = pd.to_numeric(df_month[col], errors="coerce").round().astype("Int64")

    if "store_and_fwd_flag" in df_month.columns:
        df_month["store_and_fwd_flag"] = (
            df_month["store_and_fwd_flag"].astype("string").str.replace(",", "", regex=False).str.strip()
        )

    dates = sorted(df_month["dt"].dropna().unique().tolist())
    if len(dates) <= args.holdout_days or args.holdout_days < 0:
        raise ValueError(f"holdout_days={args.holdout_days} không hợp lệ (chỉ có {len(dates)} ngày).")

    holdout_dates = dates[len(dates) - args.holdout_days :] if args.holdout_days else []

    raw_trips_dir = output_root / "raw" / "trips"
    staging_dir = output_root / "incremental_staging"
    raw_trips_dir.mkdir(parents=True, exist_ok=True)
    staging_dir.mkdir(parents=True, exist_ok=True)

    total_bytes = 0
    partitions = []

    for day_str in dates:
        day_df = df_month.loc[df_month["dt"] == day_str].drop(columns=["dt"])
        is_holdout = day_str in holdout_dates
        base_dir = staging_dir if is_holdout else raw_trips_dir
        out_csv = base_dir / f"dt={day_str}" / "trips.csv"
        out_csv.parent.mkdir(parents=True, exist_ok=True)

        day_df.to_csv(out_csv, index=False, date_format="%Y-%m-%d %H:%M:%S")
        size_bytes = out_csv.stat().st_size
        total_bytes += size_bytes

        partitions.append(
            {
                "dt": day_str,
                "split": "holdout" if is_holdout else "initial",
                "rows": int(len(day_df)),
                "bytes": int(size_bytes),
            }
        )
        label = "HOLDOUT" if is_holdout else "RAW"
        print(f"[{label}] dt={day_str} | {len(day_df):,} dòng | {size_bytes / (1024 * 1024):.2f} MiB")

    if args.zones_csv:
        zones_src = Path(args.zones_csv)
        if not zones_src.exists():
            raise FileNotFoundError(f"Không tìm thấy file zones: {zones_src}")
        zones_dst = output_root / "raw" / "zones" / "taxi_zone_lookup.csv"
        zones_bytes = clean_zones_csv(zones_src, zones_dst)
        total_bytes += zones_bytes
        print(f"[ZONES] {zones_dst} | {zones_bytes / 1024:.2f} KiB")

    if total_bytes >= MAX_BYTES:
        raise RuntimeError(f"Tổng dung lượng ({total_bytes / (1024 ** 3):.2f} GiB) vượt mức 5 GB!")

    manifest = {
        "source_file": input_path.name,
        "target_month": target_month,
        "raw_parquet_rows": int(raw_rows),
        "filtered_month_rows": int(len(df_month)),
        "initial_days": len(dates) - len(holdout_dates),
        "holdout_days": len(holdout_dates),
        "holdout_dates": holdout_dates,
        "total_csv_mib": round(total_bytes / (1024 * 1024), 2),
        "partitions": partitions,
    }
    manifest_path = output_root / "dataset_manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    print(
        f"\nHoàn tất: {manifest['initial_days']} ngày đầu + {manifest['holdout_days']} ngày holdout | "
        f"Tổng CSV: {manifest['total_csv_mib']:.2f} MiB"
    )


if __name__ == "__main__":
    main()
