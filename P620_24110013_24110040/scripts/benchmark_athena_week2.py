"""Chạy bộ SQL Athena Tuần 2 và đo Data Scanned / Execution Time / Chi phí ước tính."""

import argparse
import csv
import re
import time
from pathlib import Path

ATHENA_PRICE_PER_TB_USD = 5.0
MIN_BILLED_BYTES = 10 * 1024 * 1024  # Mức tính tối thiểu 10 MB / query của Athena
BYTES_PER_MIB = 1024 * 1024
BYTES_PER_TB = 1024 ** 4


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Chạy benchmark SQL Athena Tuần 2.")
    parser.add_argument("--region", default="us-east-1", help="AWS region")
    parser.add_argument("--workgroup", default="datalake-analytics-wg", help="Athena Workgroup")
    parser.add_argument("--database", default="datalake_nyc_taxi_db", help="Glue Database")
    parser.add_argument(
        "--sql-file",
        default="sql/01_analytics_queries.sql",
        help="File SQL chứa các truy vấn có đánh dấu -- [NAME: <tên>]",
    )
    parser.add_argument(
        "--output-csv",
        default="evidence/week2/benchmark_results.csv",
        help="Đường dẫn lưu kết quả thống kê CSV",
    )
    parser.add_argument("--poll-seconds", type=float, default=1.5, help="Chu kỳ kiểm tra trạng thái query")
    return parser.parse_args()


def split_named_queries(sql_text: str) -> list[tuple[str, str]]:
    """Tách file SQL thành danh sách (query_name, sql_statement) dựa theo comment -- [NAME: ...]."""
    pattern = re.compile(r"^--\s*\[NAME:\s*([^\]]+)\]\s*$", re.MULTILINE)
    matches = list(pattern.finditer(sql_text))
    if not matches:
        raw_parts = [stmt.strip() for stmt in sql_text.split(";") if stmt.strip()]
        return [(f"Q{idx:02d}", stmt) for idx, stmt in enumerate(raw_parts, start=1)]

    queries: list[tuple[str, str]] = []
    for idx, match in enumerate(matches):
        name = match.group(1).strip()
        start = match.end()
        end = matches[idx + 1].start() if idx + 1 < len(matches) else len(sql_text)
        block = sql_text[start:end].strip()
        # Loại bỏ dòng comment thuần ở đầu/cuối và dấu chấm phẩy kết thúc
        lines = [line for line in block.splitlines() if not line.strip().startswith("--")]
        stmt = "\n".join(lines).strip().rstrip(";").strip()
        if stmt:
            queries.append((name, stmt))
    return queries


def run_athena_query(client, query: str, database: str, workgroup: str, poll_seconds: float) -> dict:
    """Thực thi một câu SQL trên Athena và trả về thống kê quét dữ liệu."""
    resp = client.start_query_execution(
        QueryString=query,
        QueryExecutionContext={"Database": database},
        WorkGroup=workgroup,
    )
    execution_id = resp["QueryExecutionId"]

    while True:
        detail = client.get_query_execution(QueryExecutionId=execution_id)["QueryExecution"]
        state = detail["Status"]["State"]
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(poll_seconds)

    reason = detail["Status"].get("StateChangeReason", "")
    stats = detail.get("Statistics", {})
    scanned_bytes = int(stats.get("DataScannedInBytes", 0))
    billed_bytes = max(MIN_BILLED_BYTES, scanned_bytes) if state == "SUCCEEDED" else 0
    exec_ms = int(stats.get("EngineExecutionTimeInMillis", 0))
    total_ms = int(stats.get("TotalExecutionTimeInMillis", 0))
    est_cost_usd = (billed_bytes / BYTES_PER_TB) * ATHENA_PRICE_PER_TB_USD

    return {
        "execution_id": execution_id,
        "state": state,
        "scanned_bytes": scanned_bytes,
        "scanned_mib": round(scanned_bytes / BYTES_PER_MIB, 3),
        "billed_mib": round(billed_bytes / BYTES_PER_MIB, 2),
        "engine_exec_ms": exec_ms,
        "total_exec_ms": total_ms,
        "est_cost_usd": round(est_cost_usd, 6),
        "error": reason if state != "SUCCEEDED" else "",
    }


def main() -> None:
    args = parse_args()
    sql_path = Path(args.sql_file)
    if not sql_path.exists():
        raise FileNotFoundError(f"Không tìm thấy file SQL: {sql_path}")

    queries = split_named_queries(sql_path.read_text(encoding="utf-8"))
    if not queries:
        raise ValueError(f"Không trích xuất được câu SQL nào từ {sql_path}")

    import boto3

    athena = boto3.client("athena", region_name=args.region)
    results = []

    print(f"Chạy {len(queries)} truy vấn trên Workgroup={args.workgroup}, DB={args.database}...\n")
    for name, stmt in queries:
        res = run_athena_query(athena, stmt, args.database, args.workgroup, args.poll_seconds)
        row = {"query_name": name, **res}
        results.append(row)
        print(
            f"[{row['state']:9}] {name:38} | "
            f"Scanned: {row['scanned_mib']:8.3f} MiB | "
            f"Billed: {row['billed_mib']:6.2f} MiB | "
            f"Time: {row['engine_exec_ms']:5} ms | "
            f"ID: {row['execution_id']}"
        )
        if row["error"]:
            print(f"            -> Error: {row['error']}")

    out_path = Path(args.output_csv)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "query_name",
        "state",
        "scanned_bytes",
        "scanned_mib",
        "billed_mib",
        "engine_exec_ms",
        "total_exec_ms",
        "est_cost_usd",
        "execution_id",
        "error",
    ]
    with out_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(results)

    print(f"\nĐã xuất kết quả tại: {out_path}")


if __name__ == "__main__":
    main()
