import csv
import hashlib
import io
import os
from collections import defaultdict
from datetime import date, datetime, timezone
from typing import Any

from azure.cosmos import CosmosClient, PartitionKey

from azurite_crud import download_blob


COSMOS_DATABASE = os.getenv("COSMOS_DATABASE", "day2_lab")
LAYER_CONTAINERS = {
    "bronze": os.getenv("COSMOS_BRONZE_CONTAINER", "bronze"),
    "silver": os.getenv("COSMOS_SILVER_CONTAINER", "silver"),
    "gold": os.getenv("COSMOS_GOLD_CONTAINER", "gold"),
}
REQUIRED_COLUMNS = {
    "Date",
    "Product_ID",
    "Base_Sales",
    "Marketing_Campaign",
    "Marketing_Effect",
    "Seasonal_Trend",
    "Seasonal_Effect",
    "Price",
    "Discount",
    "Competitor_Price",
    "Stock_Availability",
    "Public_Holiday",
    "Demand",
}


def get_cosmos_database():
    client = CosmosClient(
        os.getenv("COSMOS_ENDPOINT", "http://localhost:8081"),
        credential=os.getenv(
            "COSMOS_KEY",
            "C2y6yDjf5/R+ob0N8A7Cgv30VRDJIWEHLMH+4QDU5DE2nQ9nDuVTqobD4b8mGGyPMb"
            "IZnqyMsEcaGQy67XIw/Jw==",
        ),
        enable_endpoint_discovery=False,
    )
    return client.create_database_if_not_exists(id=COSMOS_DATABASE)


def _get_layer_container(database, layer: str):
    return database.create_container_if_not_exists(
        id=LAYER_CONTAINERS[layer],
        partition_key=PartitionKey(path="/Product_ID"),
    )


def _parse_rows(csv_bytes: bytes) -> list[dict[str, str]]:
    try:
        text = csv_bytes.decode("utf-8-sig")
    except UnicodeDecodeError as error:
        raise ValueError("CSV must be encoded as UTF-8.") from error

    reader = csv.DictReader(io.StringIO(text))
    headers = set(reader.fieldnames or [])
    missing_columns = REQUIRED_COLUMNS - headers
    if missing_columns:
        raise ValueError(
            "CSV is missing required columns: " + ", ".join(sorted(missing_columns))
        )

    rows = []
    for row_number, row in enumerate(reader, start=2):
        if None in row:
            raise ValueError(f"CSV row {row_number} has an inconsistent number of columns.")
        rows.append({column: value or "" for column, value in row.items()})
    if not rows:
        raise ValueError("CSV contains no data rows.")
    return rows


def validate_csv(csv_bytes: bytes) -> None:
    rows = _parse_rows(csv_bytes)
    _clean_silver_records(rows, "validation", datetime.now(timezone.utc).isoformat())


def _to_boolean(value: str, column: str) -> bool:
    normalized = value.strip().lower()
    if normalized not in {"true", "false"}:
        raise ValueError(f"{column} must be 'true' or 'false'.")
    return normalized == "true"


def _record_id(blob_name: str, row_number: int) -> str:
    source_id = hashlib.sha256(blob_name.encode("utf-8")).hexdigest()[:16]
    return f"{source_id}-{row_number}"


def _silver_record(
    row: dict[str, str],
    row_number: int,
    blob_name: str,
    ingested_at: str,
) -> dict[str, Any] | None:
    normalized_row = {column: value.strip() for column, value in row.items()}
    if any(not normalized_row[column] for column in REQUIRED_COLUMNS):
        return None

    try:
        record: dict[str, Any] = dict(normalized_row)
        record.update(
            {
                "id": _record_id(blob_name, row_number),
                "Date": date.fromisoformat(normalized_row["Date"]).isoformat(),
                "Base_Sales": int(normalized_row["Base_Sales"]),
                "Marketing_Effect": float(normalized_row["Marketing_Effect"]),
                "Seasonal_Effect": float(normalized_row["Seasonal_Effect"]),
                "Price": float(normalized_row["Price"]),
                "Discount": float(normalized_row["Discount"]),
                "Competitor_Price": float(normalized_row["Competitor_Price"]),
                "Stock_Availability": int(normalized_row["Stock_Availability"]),
                "Public_Holiday": _to_boolean(
                    normalized_row["Public_Holiday"], "Public_Holiday"
                ),
                "Demand": int(normalized_row["Demand"]),
                "_source_blob": blob_name,
                "_ingested_at": ingested_at,
            }
        )
        return record
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError(f"Invalid value in CSV row {row_number}: {error}") from error


def _clean_silver_records(
    rows: list[dict[str, str]],
    blob_name: str,
    ingested_at: str,
) -> list[dict[str, Any]]:
    records = []
    seen_rows = set()
    for row_number, row in enumerate(rows, start=2):
        record = _silver_record(row, row_number, blob_name, ingested_at)
        if record is None:
            continue
        signature = tuple(record[column] for column in sorted(REQUIRED_COLUMNS))
        if signature in seen_rows:
            continue
        seen_rows.add(signature)
        records.append(record)

    if not records:
        raise ValueError("CSV has no complete rows to process after cleaning.")
    return records


def _gold_records(records: list[dict[str, Any]], blob_name: str) -> list[dict[str, Any]]:
    totals: dict[str, dict[str, int]] = defaultdict(
        lambda: {"observations": 0, "total_demand": 0, "total_base_sales": 0}
    )
    for record in records:
        summary = totals[record["Product_ID"]]
        summary["observations"] += 1
        summary["total_demand"] += record["Demand"]
        summary["total_base_sales"] += record["Base_Sales"]

    ingested_at = datetime.now(timezone.utc).isoformat()
    return [
        {
            "id": hashlib.sha256(
                f"{blob_name}:{product_id}".encode("utf-8")
            ).hexdigest()[:32],
            "Product_ID": product_id,
            **summary,
            "average_demand": summary["total_demand"] / summary["observations"],
            "_source_blob": blob_name,
            "_ingested_at": ingested_at,
        }
        for product_id, summary in totals.items()
    ]


def ingest_blob(blob_name: str) -> dict[str, int]:
    rows = _parse_rows(download_blob(blob_name))
    ingested_at = datetime.now(timezone.utc).isoformat()
    bronze_records = []
    for row_number, row in enumerate(rows, start=2):
        bronze_record = dict(row)
        bronze_record.update(
            {
                "id": _record_id(blob_name, row_number),
                "_source_blob": blob_name,
                "_ingested_at": ingested_at,
            }
        )
        bronze_records.append(bronze_record)
    silver_records = _clean_silver_records(rows, blob_name, ingested_at)
    gold_records = _gold_records(silver_records, blob_name)

    database = get_cosmos_database()
    bronze = _get_layer_container(database, "bronze")
    silver = _get_layer_container(database, "silver")
    gold = _get_layer_container(database, "gold")

    for bronze_record in bronze_records:
        bronze.upsert_item(bronze_record)
    for record in silver_records:
        silver.upsert_item(record)

    for record in gold_records:
        gold.upsert_item(record)

    return {
        "bronze_records": len(rows),
        "silver_records": len(silver_records),
        "gold_records": len(gold_records),
    }


if __name__ == "__main__":
    blob_name = os.getenv("BLOB_NAME")
    if not blob_name:
        raise SystemExit("Set BLOB_NAME to the name of a CSV blob to ingest.")
    print(ingest_blob(blob_name))
