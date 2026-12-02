import unittest
from unittest.mock import Mock, patch

from fastapi.testclient import TestClient

from app import app
from medallion_ingestion import ingest_blob, validate_csv


CSV_CONTENT = (
    b"Date,Product_ID,Base_Sales,Marketing_Campaign,Marketing_Effect,"
    b"Seasonal_Trend,Seasonal_Effect,Price,Discount,Competitor_Price,"
    b"Stock_Availability,Public_Holiday,Demand\n"
    b"2023-01-01,P001,65,Social Media,1.5,Spring,1.0,73.5,0.07,64.2,"
    b"491,False,60570\n"
    b"2023-01-02,P001,35,Email,0.5,Winter,0.8,70.0,0.05,62.0,"
    b"300,True,30000\n"
)


class IngestionApiTests(unittest.TestCase):
    def setUp(self):
        self.client = TestClient(app)

    def test_upload_validates_then_stores_and_ingests_csv(self):
        with (
            patch("app.upload_csv", return_value="uploads/demand.csv") as upload,
            patch(
                "app.ingest_blob",
                return_value={
                    "bronze_records": 2,
                    "silver_records": 2,
                    "gold_records": 1,
                },
            ) as ingest,
        ):
            response = self.client.post(
                "/upload",
                headers={"X-Role": "gold"},
                files={"file": ("demand.csv", CSV_CONTENT, "text/csv")},
            )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["blob_name"], "uploads/demand.csv")
        self.assertEqual(response.json()["gold_records"], 1)
        upload.assert_called_once_with(CSV_CONTENT, "demand.csv")
        ingest.assert_called_once_with("uploads/demand.csv")

    def test_upload_rejects_bad_numeric_data_before_blob_write(self):
        invalid_csv = CSV_CONTENT.replace(b",65,", b",not-a-number,")
        with patch("app.upload_csv") as upload:
            response = self.client.post(
                "/upload",
                headers={"X-Role": "gold"},
                files={"file": ("demand.csv", invalid_csv, "text/csv")},
            )

        self.assertEqual(response.status_code, 400)
        upload.assert_not_called()

    def test_upload_requires_gold_role_and_csv_extension(self):
        denied = self.client.post(
            "/upload",
            headers={"X-Role": "silver"},
            files={"file": ("demand.csv", CSV_CONTENT, "text/csv")},
        )
        wrong_extension = self.client.post(
            "/upload",
            headers={"X-Role": "gold"},
            files={"file": ("demand.txt", CSV_CONTENT, "text/plain")},
        )

        self.assertEqual(denied.status_code, 403)
        self.assertEqual(wrong_extension.status_code, 400)

    def test_layer_endpoints_return_records_for_authorized_roles(self):
        records = [{"id": "row-1", "Product_ID": "P001"}]
        container = Mock()
        container.query_items.side_effect = lambda **_kwargs: iter(records)
        database = Mock()
        database.get_container_client.return_value = container

        with patch("app.get_cosmos_database", return_value=database):
            for layer, role in (
                ("bronze", "bronze"),
                ("silver", "silver"),
                ("gold", "gold"),
            ):
                with self.subTest(layer=layer):
                    response = self.client.get(
                        f"/{layer}?limit=1",
                        headers={"X-Role": role},
                    )
                    self.assertEqual(response.status_code, 200)
                    self.assertEqual(response.json(), {"layer": layer, "items": records})

        self.assertEqual(database.get_container_client.call_count, 3)

    def test_layer_endpoints_reject_missing_and_insufficient_roles(self):
        missing_role = self.client.get("/bronze")
        denied_gold = self.client.get("/gold", headers={"X-Role": "bronze"})
        invalid_limit = self.client.get(
            "/bronze?limit=0",
            headers={"X-Role": "bronze"},
        )

        self.assertEqual(missing_role.status_code, 401)
        self.assertEqual(denied_gold.status_code, 403)
        self.assertEqual(invalid_limit.status_code, 422)


class CsvIngestionTests(unittest.TestCase):
    def test_validate_csv_rejects_invalid_boolean_before_upload(self):
        invalid_csv = CSV_CONTENT.replace(b",491,False,", b",491,yes,")

        with self.assertRaisesRegex(ValueError, "Public_Holiday"):
            validate_csv(invalid_csv)

    def test_silver_drops_incomplete_and_duplicate_rows(self):
        incomplete_row = (
            b"2023-01-03,P001,,Email,0.5,Winter,0.8,70.0,0.05,62.0,"
            b"300,True,30000\n"
        )
        duplicate_row = (
            b"2023-01-01,P001,65,Social Media,1.5,Spring,1.0,73.5,0.07,64.2,"
            b"491,False,60570\n"
        )
        csv_with_incomplete_and_duplicate = (
            CSV_CONTENT.splitlines(keepends=True)[0]
            + duplicate_row
            + duplicate_row
            + incomplete_row
        )

        class FakeContainer:
            def __init__(self):
                self.items = []

            def upsert_item(self, item):
                self.items.append(item)

        containers = {
            "bronze": FakeContainer(),
            "silver": FakeContainer(),
            "gold": FakeContainer(),
        }
        with (
            patch(
                "medallion_ingestion.download_blob",
                return_value=csv_with_incomplete_and_duplicate,
            ),
            patch("medallion_ingestion.get_cosmos_database", return_value=Mock()),
            patch(
                "medallion_ingestion._get_layer_container",
                side_effect=lambda _database, layer: containers[layer],
            ),
        ):
            counts = ingest_blob("uploads/cleaning.csv")

        self.assertEqual(
            counts,
            {"bronze_records": 3, "silver_records": 1, "gold_records": 1},
        )
        self.assertEqual(len(containers["bronze"].items), 3)
        self.assertEqual(len(containers["silver"].items), 1)
        self.assertEqual(containers["gold"].items[0]["observations"], 1)

    def test_validation_rejects_csv_with_no_complete_rows(self):
        incomplete_csv = CSV_CONTENT.splitlines(keepends=True)[0] + (
            b"2023-01-03,P001,,Email,0.5,Winter,0.8,70.0,0.05,62.0,"
            b"300,True,30000\n"
        )

        with self.assertRaisesRegex(ValueError, "no complete rows"):
            validate_csv(incomplete_csv)

    def test_ingest_writes_bronze_silver_and_aggregated_gold(self):
        class FakeContainer:
            def __init__(self):
                self.items = []

            def upsert_item(self, item):
                self.items.append(item)

        containers = {
            "bronze": FakeContainer(),
            "silver": FakeContainer(),
            "gold": FakeContainer(),
        }

        with (
            patch("medallion_ingestion.download_blob", return_value=CSV_CONTENT),
            patch("medallion_ingestion.get_cosmos_database", return_value=Mock()),
            patch(
                "medallion_ingestion._get_layer_container",
                side_effect=lambda _database, layer: containers[layer],
            ),
        ):
            counts = ingest_blob("uploads/demand.csv")

        self.assertEqual(
            counts,
            {"bronze_records": 2, "silver_records": 2, "gold_records": 1},
        )
        self.assertEqual(containers["bronze"].items[0]["Demand"], "60570")
        self.assertEqual(containers["silver"].items[0]["Demand"], 60570)
        self.assertEqual(containers["gold"].items[0]["total_demand"], 90570)


if __name__ == "__main__":
    unittest.main()
