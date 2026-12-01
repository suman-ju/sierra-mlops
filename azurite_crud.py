import os
from pathlib import PurePosixPath
from uuid import uuid4

from azure.core.exceptions import ResourceExistsError
from azure.storage.blob import BlobServiceClient


DEFAULT_CONNECTION_STRING = (
    "DefaultEndpointsProtocol=http;"
    "AccountName=devstoreaccount1;"
    "AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/"
    "K1SZFPTOtr/KBHBeksoGMGw==;"
    "BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;"
)
BLOB_CONTAINER = os.getenv("BLOB_CONTAINER", "csv-uploads")


def get_blob_service() -> BlobServiceClient:
    connection_string = os.getenv(
        "AZURE_STORAGE_CONNECTION_STRING", DEFAULT_CONNECTION_STRING
    )
    return BlobServiceClient.from_connection_string(connection_string)


def ensure_blob_container(container_name: str = BLOB_CONTAINER):
    container = get_blob_service().get_container_client(container_name)
    try:
        container.create_container()
    except ResourceExistsError:
        pass
    return container


def upload_csv(contents: bytes, filename: str) -> str:
    safe_filename = PurePosixPath(filename.replace("\\", "/")).name
    blob_name = f"uploads/{uuid4().hex}_{safe_filename}"
    container = ensure_blob_container()
    container.get_blob_client(blob_name).upload_blob(contents, overwrite=True)
    return blob_name


def download_blob(blob_name: str) -> bytes:
    container = get_blob_service().get_container_client(BLOB_CONTAINER)
    return container.get_blob_client(blob_name).download_blob().readall()
