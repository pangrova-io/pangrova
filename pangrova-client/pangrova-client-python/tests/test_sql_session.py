"""SQL session typed SDK wire contract over actual loopback HTTP."""

import unittest

from pangrova import Client, ProtocolError, SqlSessionSelection, SqlSessionRevision
from test_client import CoordinatorFixture, coordinator

SESSION = "12345678-1234-1234-1234-123456789abc"
QUERY = "87654321-4321-4321-4321-cba987654321"


def revision(number, **properties):
    return {"session_id": SESSION, "revision": number, "properties": properties,
            "expires_at": "2026-12-01T00:00:00Z"}


class SqlSessionContractTest(unittest.TestCase):
    def test_selected_submission_uses_explicit_overrides_and_keys(self):
        fixture = CoordinatorFixture()
        fixture.query_id = QUERY

        def route(method, path, body):
            if method == "POST" and path == "/v1/sql-sessions":
                return 200, revision(0, schema="stored")
            if method == "GET" and path == f"/v1/sql-sessions/{SESSION}":
                return 200, revision(2, schema="latest")
            if method == "GET" and path == f"/v1/sql-sessions/{SESSION}/receipts/{QUERY}":
                return 200, revision(1, schema="accepted")
            if method == "DELETE" and path == f"/v1/sql-sessions/{SESSION}":
                return 204, None
            if method == "POST" and path == "/v1/query/submit":
                return 200, fixture.receipt(body)
            return 404, {"message": "unknown fixture route"}

        fixture.override = route
        with coordinator(fixture) as url, Client(url, allow_insecure=True, token="fixture", schema="legacy") as client:
            opened = client.open_sql_session({"schema": "stored"}, 300000, idempotency_key="open-stable")
            self.assertEqual(opened.selection, SqlSessionSelection(SESSION, 0))
            with self.assertRaises(TypeError):
                opened.properties["schema"] = "replacement"
            client.submit("SELECT 1", sql_session=opened.selection,
                          session_properties={"timezone": "UTC"}, idempotency_key="query-stable")
            self.assertEqual(fixture.requests[0][2]["Idempotency-Key"], "open-stable")
            self.assertEqual(fixture.requests[0][3], {"properties": {"schema": "stored"}, "lifetime_ms": 300000})
            self.assertEqual(fixture.requests[1][2]["Idempotency-Key"], "query-stable")
            self.assertEqual(fixture.requests[1][3], {"query": "SELECT 1", "session_properties": {"timezone": "UTC"},
                                                     "sql_session": {"session_id": SESSION, "revision": 0}})
            self.assertEqual(client.get_sql_session(SESSION).revision, 2)
            self.assertEqual(client.get_sql_session_receipt(SESSION, QUERY).properties["schema"], "accepted")
            client.close_sql_session(SESSION)
            self.assertEqual(fixture.requests[-1][0], "DELETE")
            client.submit("SELECT 1", idempotency_key="legacy")
            self.assertEqual(fixture.requests[-1][3], {"query": "SELECT 1", "session_properties": {"schema": "legacy"}})
            before = len(fixture.requests)
            with self.assertRaises(ValueError):
                client.submit("SELECT 1", sql_session=opened.selection)
            with self.assertRaises(ValueError):
                client.submit("SELECT 1", sql_session=opened.selection, idempotency_key="bad,ambiguous")
            self.assertEqual(len(fixture.requests), before)

    def test_set_session_parameters_preserve_exact_sql_literal_type(self):
        fixture = CoordinatorFixture()
        fixture.query_id = QUERY
        fixture.override = lambda method, path, body: (200, fixture.receipt(body))
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            selection = SqlSessionSelection(SESSION, 0)
            client.submit("SET schema = ?", ("team's_sales",), sql_session=selection,
                          idempotency_key="set-text")
            client.submit("SET schema = ?", (None,), sql_session=selection,
                          idempotency_key="set-null")
            self.assertEqual(fixture.requests[-2][3]["query"], "SET schema =  'team''s_sales' ")
            self.assertEqual(fixture.requests[-1][3]["query"], "SET schema =  NULL ")

    def test_selected_submission_does_not_combine_legacy_branch_selection(self):
        fixture = CoordinatorFixture()
        fixture.state = "FINISHED"
        fixture.drained = True
        selected = {"table": "lake.raw.table", "branch": "research"}
        def response(method, path, body):
            if path == "/v1/query/submit":
                return 200, fixture.receipt(body)
            return 200, fixture.status() | {"branch_selection": selected}
        fixture.override = response
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            client.submit("USE BRANCH research ON lake.raw.table").wait()
            before = len(fixture.requests)
            with self.assertRaisesRegex(ValueError, "legacy branch routes"):
                client.submit("SELECT 1", sql_session=SqlSessionSelection(SESSION, 0),
                              idempotency_key="selected")
            self.assertEqual(len(fixture.requests), before)

    def test_receipt_and_selector_reject_ambiguous_numeric_or_identity_values(self):
        for invalid in (True, 1.5, "1", -1, 2**63):
            with self.assertRaises(ValueError):
                SqlSessionSelection(SESSION, invalid)
        for invalid in ({"session_id": SESSION, "properties": {}, "expires_at": "2026-12-01T00:00:00Z"},
                        revision(True), revision(1.5), revision("1")):
            with self.assertRaises(ProtocolError):
                SqlSessionRevision.from_wire(invalid)

        fixture = CoordinatorFixture()
        fixture.override = lambda method, path, body: (200, {
            **revision(1, schema="later"), "session_id": QUERY})
        with coordinator(fixture) as url, Client(url, allow_insecure=True) as client:
            with self.assertRaises(ProtocolError):
                client.get_sql_session(SESSION)
