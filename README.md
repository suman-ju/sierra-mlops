# Sierra MLOps CSV Ingestion

FastAPI service that stores uploaded CSV files in Azure Blob Storage and ingests
their rows into bronze, silver, and gold Azure Cosmos DB containers.

## Run locally

Docker Compose starts the API with Azurite and the Azure Cosmos DB Linux
emulator. The included emulator credentials are for local development only.

```powershell
Copy-Item .env.example .env
docker compose up --build
```

Wait for the Cosmos emulator readiness endpoint to return successfully before
testing requests:

```powershell
Invoke-WebRequest http://localhost:18080/ready
```

The API is available at `http://localhost:8000`; interactive API documentation
is at `http://localhost:8000/docs`. The emulators are also available at
`http://localhost:10001` (Azurite Blob), `http://localhost:18081` (Cosmos
gateway), and `http://localhost:1236` (Cosmos Data Explorer). Upload a CSV
using the included sample:

```powershell
curl.exe -X POST http://localhost:8000/upload `
  -H "X-Role: gold" `
  -F "file=@demand_forecasting_data.csv"
```

The CSV must include `Date`, `Product_ID`, `Base_Sales`, `Marketing_Campaign`,
`Marketing_Effect`, `Seasonal_Trend`, `Seasonal_Effect`, `Price`, `Discount`,
`Competitor_Price`, `Stock_Availability`, `Public_Holiday`, and `Demand`.
Numeric fields and `Public_Holiday` (`true` or `false`) are validated before
the file is written to Blob Storage. Bronze preserves the parsed source values.
Silver trims text, standardizes the date and numeric/boolean types, drops rows
with missing required values, and removes duplicate records across the required
columns. Uploads with no complete rows are rejected. Gold aggregates the
cleaned, deduplicated Silver records by product.

Read ingested data with `GET /bronze`, `GET /silver`, or `GET /gold`. All
endpoints require an `X-Role` header with `gold`, `silver`, or `bronze`.
`gold` can read all layers; `silver` can read bronze and silver; and `bronze`
can read only bronze. Add `?limit=25` to limit a response (allowed range:
1–500). This header-based role check is an application-level demo policy, not
identity authentication; put the API behind a trusted authentication layer
before exposing it outside a development environment.

## Azure configuration

Set these environment variables when running the API against Azure resources:

| Variable | Purpose |
| --- | --- |
| `AZURE_STORAGE_CONNECTION_STRING` | Azure Storage account connection string |
| `BLOB_CONTAINER` | Blob container for uploaded CSV files (default: `csv-uploads`) |
| `COSMOS_ENDPOINT` | Azure Cosmos DB for NoSQL account endpoint |
| `COSMOS_KEY` | Cosmos DB key; provide it through a secret store/environment, not source control |
| `COSMOS_DATABASE` | Database name (default: `day2_lab`) |
| `COSMOS_BRONZE_CONTAINER` | Bronze container name (default: `bronze`) |
| `COSMOS_SILVER_CONTAINER` | Silver container name (default: `silver`) |
| `COSMOS_GOLD_CONTAINER` | Gold container name (default: `gold`) |

The application creates the Blob container, Cosmos database, and layer
containers if they do not already exist. For Azure-hosted deployments, use
Azure-managed secrets or another secret manager rather than the local emulator
credentials in `.env.example`.

## Tests

Install the application and test dependencies, then run all endpoint and
ingestion tests:

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements.txt -r requirements-dev.txt
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

The tests use mocked Azure clients and do not require Docker or live Azure
resources.
