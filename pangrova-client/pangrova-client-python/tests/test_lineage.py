"""Public logical lineage over the existing Coordinator HTTPS contract."""

from dataclasses import FrozenInstanceError
from pathlib import Path
from urllib.parse import parse_qs, urlsplit
import unittest

from pangrova import Client, LineageColumn, LineageDataset, QueryLineage
from test_client import CoordinatorFixture, coordinator


QUERY = "query 样本"
SOURCE = "lake.raw.观察"
TARGET = "lake.training.samples"


def fact(query=QUERY, phase="COMPLETE"):
    return {
        "queryId": query,
        "phase": phase,
        "timestampMs": 1_700_000_000_000,
        "sql": "CREATE TABLE lake.training.samples AS SELECT id FROM lake.raw.observations",
        "inputs": [{"namespace": "pangrova", "name": SOURCE,
                    "columns": [{"name": "id", "derivation": "DIRECT"}]}],
        "outputs": [{"namespace": "pangrova", "name": TARGET,
                     "columns": [{"name": "id", "derivation": "DIRECT"},
                                 {"name": "caption", "derivation": "TRANSFORM"},
                                 {"name": "count", "derivation": "AGGREGATE"}]}],
    }


class LineageClientTest(unittest.TestCase):
    def setUp(self):
        tls = Path(__file__).resolve().parents[3] / (
            "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls")
        self.cert = str(tls / "localhost-cert.pem")
        self.key = str(tls / "localhost-key.pem")

    def test_exact_terminal_lookup_preserves_all_columns(self):
        fixture = CoordinatorFixture()

        def response(method, path, body):
            parsed = urlsplit(path)
            self.assertEqual((method, parsed.path, parse_qs(parsed.query), body),
                             ("GET", "/v1/lineage/query", {"query_id": [QUERY]}, None))
            return 200, fact()

        fixture.override = response
        with coordinator(fixture, (self.cert, self.key)) as url:
            with Client(url, token="lineage-fixture-token", ca_file=self.cert) as client:
                observed = client.lineage_by_query(QUERY)
                self.assertIsInstance(observed, QueryLineage)
                self.assertEqual((observed.query_id, observed.phase, observed.timestamp_ms),
                                 (QUERY, "COMPLETE", 1_700_000_000_000))
                self.assertEqual(observed.inputs, (
                    LineageDataset("pangrova", SOURCE, (LineageColumn("id", "DIRECT"),)),))
                self.assertEqual(observed.outputs[0].columns, (
                    LineageColumn("id", "DIRECT"), LineageColumn("caption", "TRANSFORM"),
                    LineageColumn("count", "AGGREGATE"),
                ))
                self.assertEqual(observed.sql, fact()["sql"])
                with self.assertRaises(FrozenInstanceError):
                    observed.outputs[0].columns[0].name = "other"

        self.assertEqual(len(fixture.requests), 1)
        self.assertEqual(fixture.requests[0][2]["Authorization"], "Bearer lineage-fixture-token")
        self.assertIn("query%20%E6%A0%B7%E6%9C%AC", fixture.requests[0][1])

    def test_bounded_source_target_and_empty_history_use_existing_contract(self):
        fixture = CoordinatorFixture()
        expected = [("/v1/lineage/source", SOURCE, "2"),
                    ("/v1/lineage/target", TARGET, "20"),
                    ("/v1/lineage/source", "lake.raw.new", "1")]
        nullable = fact("earlier", "FAIL")
        nullable["sql"] = None

        def response(method, path, body):
            route, dataset, limit = expected[len(fixture.requests) - 1]
            parsed = urlsplit(path)
            self.assertEqual((method, parsed.path, parse_qs(parsed.query), body),
                             ("GET", route, {"dataset": [dataset], "limit": [limit]}, None))
            return 200, {"results": [fact(), nullable] if dataset == SOURCE else
                         [fact()] if dataset == TARGET else []}

        fixture.override = response
        with coordinator(fixture, (self.cert, self.key)) as url:
            with Client(url, token="lineage-fixture-token", ca_file=self.cert) as client:
                history = client.lineage_by_source(SOURCE, limit=2)
                self.assertEqual(tuple(f.query_id for f in history), (QUERY, "earlier"))
                self.assertEqual((history[1].phase, history[1].sql), ("FAIL", None))
                self.assertEqual(client.lineage_by_target(TARGET), (history[0],))
                self.assertEqual(client.lineage_by_source("lake.raw.new", limit=1), ())
                with self.assertRaises(ValueError):
                    client.lineage_by_target(TARGET, limit=101)
        self.assertEqual(len(fixture.requests), 3)
        self.assertTrue(all(r[2]["Authorization"] == "Bearer lineage-fixture-token"
                            for r in fixture.requests))


if __name__ == "__main__":
    unittest.main()
