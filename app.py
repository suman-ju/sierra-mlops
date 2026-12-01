from itertools import islice
from typing import Annotated, Literal

from fastapi import Depends, FastAPI, File, Header, HTTPException, Query, UploadFile

from azurite_crud import upload_csv
from medallion_ingestion import (
    COSMOS_DATABASE,
    LAYER_CONTAINERS,
    get_cosmos_database,
    ingest_blob,
    validate_csv,
)


Role = Literal["gold", "silver", "bronze"]
VALID_ROLES: dict[str, Role] = {
    "gold": "gold",
    "silver": "silver",
    "bronze": "bronze",
}
LAYER_ACCESS: dict[str, set[Role]] = {
    "bronze": {"gold", "silver", "bronze"},
    "silver": {"gold", "silver"},
    "gold": {"gold"},
}

app = FastAPI(
    title="Sierra MLOps Data Ingestion API",
    description="Upload CSV files and read their bronze, silver, and gold data layers.",
    version="1.0.0",
)


def require_role(
    x_role: Annotated[str | None, Header()] = None,
) -> Role:
    if x_role is None:
        raise HTTPException(status_code=401, detail="Provide an X-Role header.")
    role = VALID_ROLES.get(x_role.strip().lower())
    if role is None:
        raise HTTPException(status_code=401, detail="X-Role must be gold, silver, or bronze.")
    return role


@app.post("/upload", summary="Upload and ingest a CSV file")
def upload(
    file: Annotated[UploadFile, File(...)],
    role: Annotated[Role, Depends(require_role)],
) -> dict[str, object]:
    if role != "gold":
        raise HTTPException(status_code=403, detail="Only the gold role can upload data.")
    if not file.filename or not file.filename.lower().endswith(".csv"):
        raise HTTPException(status_code=400, detail="Upload a file with a .csv extension.")

    contents = file.file.read()
    if not contents:
        raise HTTPException(status_code=400, detail="The uploaded CSV is empty.")
    try:
        validate_csv(contents)
        blob_name = upload_csv(contents, file.filename)
        ingestion = ingest_blob(blob_name)
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error

    return {
        "message": "CSV uploaded and ingested.",
        "blob_name": blob_name,
        "database": COSMOS_DATABASE,
        "containers": LAYER_CONTAINERS,
        **ingestion,
    }


def _read_layer(layer: str, limit: int) -> list[dict[str, object]]:
    database = get_cosmos_database()
    container = database.get_container_client(LAYER_CONTAINERS[layer])
    return list(
        islice(
            container.query_items(
                query="SELECT * FROM c",
                enable_cross_partition_query=True,
            ),
            limit,
        )
    )


def _layer_endpoint(layer: str, role: Role, limit: int) -> dict[str, object]:
    if role not in LAYER_ACCESS[layer]:
        raise HTTPException(
            status_code=403,
            detail=f"The {role} role cannot access the {layer} layer.",
        )
    return {"layer": layer, "items": _read_layer(layer, limit)}


@app.get("/bronze", summary="Read bronze-layer records")
def read_bronze(
    role: Annotated[Role, Depends(require_role)],
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
) -> dict[str, object]:
    return _layer_endpoint("bronze", role, limit)


@app.get("/silver", summary="Read silver-layer records")
def read_silver(
    role: Annotated[Role, Depends(require_role)],
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
) -> dict[str, object]:
    return _layer_endpoint("silver", role, limit)


@app.get("/gold", summary="Read gold-layer records")
def read_gold(
    role: Annotated[Role, Depends(require_role)],
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
) -> dict[str, object]:
    return _layer_endpoint("gold", role, limit)
