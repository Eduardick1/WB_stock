"""Offline examples, or an explicitly requested read-only sample of training WB."""

import argparse
import json
import re
import time
import urllib.error
import urllib.request

from tools.config import ROOT, load_settings
from tools.safety import DiagnosticError, emit, load_token


def is_id(value):
    return type(value) is int and value > 0


def validate_warehouses(body):
    if not isinstance(body, list) or any(not isinstance(w, dict) or not is_id(w.get("id")) for w in body):
        raise DiagnosticError("warehouse_schema_mismatch")
    return {w["id"] for w in body}


def validate_catalog(body):
    if not isinstance(body, dict) or not isinstance(body.get("cards"), list) or not isinstance(body.get("cursor"), dict):
        raise DiagnosticError("catalog_schema_mismatch")
    sizes = set()
    barcodes = set()
    for card in body["cards"]:
        if not isinstance(card, dict) or not is_id(card.get("nmID")) or not isinstance(card.get("sizes"), list):
            raise DiagnosticError("catalog_schema_mismatch")
        for size in card["sizes"]:
            if not isinstance(size, dict) or not is_id(size.get("chrtID")) or not isinstance(size.get("skus"), list):
                raise DiagnosticError("size_schema_mismatch")
            if any(not isinstance(b, str) or not b for b in size["skus"]):
                raise DiagnosticError("barcode_schema_mismatch")
            sizes.add(size["chrtID"])
            barcodes.update(size["skus"])
    return sizes, barcodes


def validate_stocks(body):
    if not isinstance(body, dict) or not isinstance(body.get("stocks"), list):
        raise DiagnosticError("stock_schema_mismatch")
    amounts = {}
    duplicates = 0
    for stock in body["stocks"]:
        if (not isinstance(stock, dict) or not is_id(stock.get("chrtId"))
                or type(stock.get("amount")) is not int or stock["amount"] < 0):
            raise DiagnosticError("stock_schema_mismatch")
        chrt_id, amount = stock["chrtId"], stock["amount"]
        if chrt_id in amounts:
            if amounts[chrt_id] != amount:
                raise DiagnosticError("conflicting_stock_observations")
            duplicates += 1
        amounts[chrt_id] = amount
    return amounts, duplicates


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class ReadOnlyClient:
    def __init__(self, settings, token, opener=None, clock=time.monotonic, sleep=time.sleep):
        # Revalidate even when Settings was constructed directly by a caller.
        load_settings(environ={f"WB_{k.upper()}_BASE_URL": v for k, v in settings.urls.items()})
        self.settings, self.token = settings, token
        self.opener = opener if opener is not None else urllib.request.build_opener(NoRedirect)
        self.clock, self.sleep, self.last_call = clock, sleep, None

    def request(self, method, category, path, payload=None):
        allowed = ((method, category, path) == ("GET", "marketplace", "/api/v3/warehouses")
                   or (method, category, path) == ("POST", "content", "/content/v2/get/cards/list")
                   or (method == "POST" and category == "marketplace"
                       and re.fullmatch(r"/api/v3/stocks/[1-9][0-9]*", path)))
        if not allowed:
            raise DiagnosticError("request_not_in_read_only_allowlist")
        if "/stocks/" in path:
            ids = payload.get("chrtIds") if isinstance(payload, dict) else None
            if not isinstance(ids, list) or not 1 <= len(ids) <= 1000 or not all(is_id(i) for i in ids):
                raise DiagnosticError("invalid_stock_read_batch")
        if self.last_call is not None:
            self.sleep(max(0, 1.0 - (self.clock() - self.last_call)))
        self.last_call = self.clock()
        req = urllib.request.Request(self.settings.urls[category] + path, method=method,
                                     data=None if payload is None else json.dumps(payload).encode("utf-8"),
                                     headers={"Authorization": self.token, "Content-Type": "application/json"})
        try:
            with self.opener.open(req, timeout=20) as response:
                if response.status != 200:
                    raise DiagnosticError("unexpected_http_status")
                raw = response.read(8 * 1024 * 1024 + 1)
                if len(raw) > 8 * 1024 * 1024:
                    raise DiagnosticError("response_too_large")
                return json.loads(raw)
        except urllib.error.HTTPError as error:
            code = error.code
            error.close()
            raise DiagnosticError(f"http_{code}") from None
        except (urllib.error.URLError, OSError):
            raise DiagnosticError("network_error") from None
        except (ValueError, UnicodeError):
            raise DiagnosticError("invalid_json_response") from None


def check_offline(path=ROOT / "tests/fixtures/contracts/wb-read.json"):
    try:
        fixture = json.loads(path.read_text(encoding="utf-8"))
        if fixture.get("synthetic") is not True:
            raise DiagnosticError("contract_fixture_must_be_synthetic")
        warehouses = validate_warehouses(fixture["warehouses"])
        sizes, barcodes = validate_catalog(fixture["catalog"])
        amounts, duplicates = validate_stocks(fixture["stocks"])
    except (OSError, ValueError, KeyError, TypeError):
        raise DiagnosticError("invalid_contract_fixture") from None
    if not set(amounts).issubset(sizes):
        raise DiagnosticError("fixture_stock_size_not_in_catalog")
    return {"status": "ok", "mode": "offline", "evidence": "synthetic_examples_only",
            "warehouses": len(warehouses), "sizes": len(sizes), "barcodes": len(barcodes),
            "stock_pairs": len(amounts), "duplicate_observations": duplicates}


def check_online(settings):
    if settings.warehouse_id is None:
        raise DiagnosticError("warehouse_id_required_for_online_probe")
    token = load_token(settings.token_file)
    client = ReadOnlyClient(settings, token)
    warehouses = validate_warehouses(client.request("GET", "marketplace", "/api/v3/warehouses"))
    if settings.warehouse_id not in warehouses:
        raise DiagnosticError("configured_warehouse_not_found")
    catalog = client.request("POST", "content", "/content/v2/get/cards/list", {
        "settings": {"cursor": {"limit": 100}, "filter": {"withPhoto": -1}}})
    sizes, barcodes = validate_catalog(catalog)
    ids = sorted(sizes)[:1000]
    if not ids:
        raise DiagnosticError("catalog_sample_has_no_sizes")
    amounts, duplicates = validate_stocks(client.request(
        "POST", "marketplace", f"/api/v3/stocks/{settings.warehouse_id}", {"chrtIds": ids}))
    if not set(amounts).issubset(ids):
        raise DiagnosticError("unexpected_size_in_stock_response")
    return {"status": "ok", "mode": "online_read_only", "evidence": "first_catalog_page_sample",
            "warehouse_id": settings.warehouse_id, "warehouses": len(warehouses),
            "catalog_sample_sizes": len(sizes), "catalog_sample_barcodes": len(barcodes),
            "requested_sizes": len(ids), "observed_pairs": len(amounts),
            "not_returned": len(set(ids) - amounts.keys()), "duplicate_observations": duplicates}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--offline", action="store_true")
    mode.add_argument("--online", action="store_true")
    parser.add_argument("--env-file")
    args = parser.parse_args(argv)
    try:
        report = check_online(load_settings(args.env_file)) if args.online else check_offline()
    except DiagnosticError as error:
        emit({"status": "error", "code": str(error)})
        return 1
    emit(report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
