import contextlib
import io
import json
import subprocess
import sys
import unittest
from pathlib import Path

from tools.audit_csv import audit_csv, main
from tools.check_project import temporary_workspace
from tools.config import ROOT
from tools.safety import DiagnosticError


class CsvAuditTests(unittest.TestCase):
    def test_real_fixture_counts_and_defects(self):
        report = audit_csv(ROOT / "tests/fixtures/source/stocks.csv")
        self.assertEqual((report["rows"], report["unique_barcodes"]), (3038, 3035))
        self.assertEqual(report["quantities"], {"positive": 2799, "zero": 234, "negative": 2,
                                               "fractional": 1, "non_numeric": 1, "empty": 1})
        self.assertEqual(report["syntactically_valid_nonnegative_rows"], 3033)
        self.assertEqual(len(report["duplicate_groups"]), 3)
        conflicts = [g for g in report["duplicate_groups"] if g["conflict"]]
        self.assertEqual(len(conflicts), 1)
        self.assertEqual(conflicts[0]["lines"], [1415, 2675])
        self.assertEqual(conflicts[0]["amounts"], [254, 214])
        quantity_issues = [i for i in report["issues"] if i["code"].startswith("quantity_")]
        self.assertEqual([i["line"] for i in quantity_issues], [314, 377, 1065, 1410, 2471])

    def test_identifiers_are_strings_and_identical_amounts_are_not_added(self):
        with temporary_workspace() as temp:
            path = temp / "stocks.csv"
            path.write_text("баркод;остаток\n00001;01\n1;2\n00001;1\n", encoding="utf-8")
            report = audit_csv(path)
        self.assertEqual(report["unique_barcodes"], 2)
        self.assertFalse(report["has_errors"])
        self.assertEqual(report["duplicate_groups"][0]["barcode"], "00001")
        self.assertEqual(report["duplicate_groups"][0]["amounts"], [1, 1])
        self.assertFalse(report["duplicate_groups"][0]["conflict"])

    def test_no_coercion_of_invalid_quantities(self):
        with temporary_workspace() as temp:
            path = temp / "stocks.csv"
            path.write_text("баркод;остаток\n01;-1\n02;12,5\n03;\n04;unknown\n", encoding="utf-8")
            report = audit_csv(path)
        self.assertEqual(report["syntactically_valid_nonnegative_rows"], 0)
        self.assertEqual(len(report["issues"]), 4)

    def test_malformed_rows_do_not_become_missing_zeroes(self):
        with temporary_workspace() as temp:
            path = temp / "stocks.csv"
            path.write_text("баркод;остаток\n01;5;unexpected\n02;0\n", encoding="utf-8")
            report = audit_csv(path)
        self.assertTrue(report["has_errors"])
        self.assertEqual(report["issues"], [{"line": 2, "code": "field_count"}])
        self.assertNotIn("targets", report)

    def test_invalid_header_and_value_do_not_echo_sensitive_text(self):
        canary = "PRIVATE_CANARY_NOT_FOR_OUTPUT"
        with temporary_workspace() as temp:
            path = temp / "stocks.csv"
            path.write_text(canary, encoding="utf-8")
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                self.assertEqual(main(["--path", str(path), "--json"]), 1)
            self.assertNotIn(canary, output.getvalue())
            path.write_text(f"баркод;остаток\n01;{canary}\n", encoding="utf-8")
            self.assertNotIn(canary, json.dumps(audit_csv(path)))

    def test_invalid_utf8_is_a_fixed_error(self):
        with temporary_workspace() as temp:
            path = temp / "stocks.csv"
            path.write_bytes(b"\xff\xfe")
            with self.assertRaisesRegex(DiagnosticError, "csv_unreadable_or_malformed"):
                audit_csv(path)

    def test_one_hundred_thousand_rows(self):
        with temporary_workspace() as temp:
            path = temp / "stocks.csv"
            with path.open("w", encoding="utf-8", newline="") as stream:
                stream.write("баркод;остаток\n")
                for number in range(100_000):
                    stream.write(f"{number:013d};{number % 3}\n")
            report = audit_csv(path)
        self.assertEqual((report["rows"], report["unique_barcodes"]), (100_000, 100_000))
        self.assertFalse(report["has_errors"])

    def test_cli_reports_expected_nonzero_for_real_input(self):
        result = subprocess.run([sys.executable, "-m", "tools.audit_csv", "--path",
                                 "tests/fixtures/source/stocks.csv", "--json"], cwd=ROOT,
                                capture_output=True, text=True, timeout=20)
        self.assertEqual(result.returncode, 2)
        self.assertEqual(json.loads(result.stdout)["rows"], 3038)
        self.assertEqual(result.stderr, "")
