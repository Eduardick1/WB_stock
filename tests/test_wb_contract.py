import io
import json
import urllib.error
import unittest

from tools.check_wb_contract import (ReadOnlyClient, check_offline, check_online,
                                     validate_catalog, validate_stocks)
from tools.config import ROOT, load_settings
from tools.safety import DiagnosticError, load_token, redact
from tools.check_project import temporary_workspace


def synthetic_token():
    # Constructed in memory, never stored as a complete credential-like literal.
    return ".".join(("eyJhbGciOiJIUzI1NiJ9", "eyJzeW50aGV0aWMiOnRydWV9", "syntheticsignatureonly"))


class Response:
    status = 200

    def __init__(self, body):
        self.body = json.dumps(body).encode("utf-8")

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def read(self, size):
        return self.body[:size]


class FakeOpener:
    def __init__(self, bodies=(), error=None):
        self.bodies, self.error, self.calls = iter(bodies), error, []

    def open(self, request, timeout):
        self.calls.append(request)
        if self.error:
            raise self.error
        return Response(next(self.bodies))


class ContractTests(unittest.TestCase):
    def test_offline_evidence_is_explicitly_synthetic(self):
        result = check_offline()
        self.assertEqual(result["mode"], "offline")
        self.assertEqual(result["evidence"], "synthetic_examples_only")
        self.assertEqual((result["sizes"], result["barcodes"]), (1, 2))

    def test_catalog_and_stock_identifier_casing_are_different(self):
        with self.assertRaisesRegex(DiagnosticError, "size_schema_mismatch"):
            validate_catalog({"cards": [{"nmID": 1, "sizes": [{"chrtId": 2, "skus": ["01"]}]}], "cursor": {}})
        with self.assertRaisesRegex(DiagnosticError, "stock_schema_mismatch"):
            validate_stocks({"stocks": [{"chrtID": 2, "amount": 1}]})

    def test_repeated_observations_are_not_added(self):
        amounts, duplicates = validate_stocks({"stocks": [{"chrtId": 2, "amount": 3}, {"chrtId": 2, "amount": 3}]})
        self.assertEqual(amounts, {2: 3})
        self.assertEqual(duplicates, 1)
        with self.assertRaisesRegex(DiagnosticError, "conflicting_stock_observations"):
            validate_stocks({"stocks": [{"chrtId": 2, "amount": 3}, {"chrtId": 2, "amount": 4}]})

    def test_bool_is_not_an_id_or_quantity(self):
        for record in ({"chrtId": True, "amount": 1}, {"chrtId": 1, "amount": True}):
            with self.assertRaises(DiagnosticError):
                validate_stocks({"stocks": [record]})

    def test_mutating_methods_are_rejected_before_transport(self):
        opener = FakeOpener()
        client = ReadOnlyClient(load_settings(environ={}), synthetic_token(), opener=opener)
        for method, category, path in (("PUT", "marketplace", "/api/v3/stocks/1"),
                                       ("DELETE", "marketplace", "/api/v3/stocks/1"),
                                       ("POST", "marketplace", "/api/v3/warehouses"),
                                       ("POST", "content", "/content/v2/cards/update"),
                                       ("POST", "marketplace", "/api/v3/stocks/1?x=1")):
            with self.assertRaisesRegex(DiagnosticError, "request_not_in_read_only_allowlist"):
                client.request(method, category, path, {})
        self.assertEqual(opener.calls, [])

    def test_stock_read_batch_bounds(self):
        opener = FakeOpener()
        client = ReadOnlyClient(load_settings(environ={}), synthetic_token(), opener=opener)
        for ids in ([], [1] * 1001, [True], [-1]):
            with self.assertRaisesRegex(DiagnosticError, "invalid_stock_read_batch"):
                client.request("POST", "marketplace", "/api/v3/stocks/1", {"chrtIds": ids})
        self.assertEqual(opener.calls, [])

    def test_read_request_and_rate_spacing(self):
        opener = FakeOpener([[], {"stocks": []}])
        pauses = []
        client = ReadOnlyClient(load_settings(environ={}), synthetic_token(), opener=opener,
                                clock=lambda: 1.0, sleep=pauses.append)
        client.request("GET", "marketplace", "/api/v3/warehouses")
        client.request("POST", "marketplace", "/api/v3/stocks/1", {"chrtIds": [1]})
        self.assertEqual(pauses, [1.0])
        self.assertEqual(json.loads(opener.calls[1].data), {"chrtIds": [1]})

    def test_redirect_and_remote_error_details_are_not_echoed(self):
        token = synthetic_token()
        for code in (302, 401, 429, 500):
            error = urllib.error.HTTPError("https://example.invalid", code, token, {}, io.BytesIO(token.encode()))
            client = ReadOnlyClient(load_settings(environ={}), token, opener=FakeOpener(error=error))
            with self.assertRaises(DiagnosticError) as caught:
                client.request("GET", "marketplace", "/api/v3/warehouses")
            self.assertEqual(str(caught.exception), f"http_{code}")
            self.assertNotIn(token, str(caught.exception))

    def test_token_loader_keeps_markdown_private(self):
        with temporary_workspace() as root:
            path = root / "token.md"
            token = synthetic_token()
            path.write_text("# Private\n" + token + "\n", encoding="utf-8")
            self.assertEqual(load_token(path), token)
            path.write_text("not a credential", encoding="utf-8")
            with self.assertRaisesRegex(DiagnosticError, "credential_file_must_contain_one_token"):
                load_token(path)

    def test_missing_warehouse_stops_before_credentials_or_network(self):
        with self.assertRaisesRegex(DiagnosticError, "warehouse_id_required_for_online_probe"):
            check_online(load_settings(environ={}))

    def test_redaction_covers_headers_nested_keys_and_embedded_values(self):
        token = synthetic_token()
        result = redact({"Authorization": token, "nested": {"password": "private"},
                         "message": "prefix " + token, "other": "Bearer opaque-value"})
        serialized = json.dumps(result)
        self.assertNotIn(token, serialized)
        self.assertNotIn("opaque-value", serialized)
        self.assertNotIn('"private"', serialized)

    def test_network_failure_does_not_leak_exception_text(self):
        token = synthetic_token()
        client = ReadOnlyClient(load_settings(environ={}), token,
                                opener=FakeOpener(error=urllib.error.URLError(token)))
        with self.assertRaisesRegex(DiagnosticError, "network_error") as caught:
            client.request("GET", "marketplace", "/api/v3/warehouses")
        self.assertNotIn(token, str(caught.exception))
