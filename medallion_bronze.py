import os

from medallion_ingestion import ingest_blob


if __name__ == "__main__":
    blob_name = os.getenv("BLOB_NAME")
    if not blob_name:
        raise SystemExit("Set BLOB_NAME to the name of a CSV blob to ingest.")
    print(ingest_blob(blob_name))
