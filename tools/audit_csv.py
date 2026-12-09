"""Stream a warehouse CSV and report defects without choosing stock values."""

import argparse
import csv
import re
from collections import Counter
from pathlib import Path

from tools.safety import DiagnosticError, emit


def quantity_kind(value):
    value = value.strip()
    if not value:
        return "empty", None
    if re.fullmatch(r"[+-]?[0-9]+", value):
        try:
            number = int(value)
        except ValueError:
            return "non_numeric", None
        return ("negative" if number < 0 else "zero" if number == 0 else "positive"), number
    if re.fullmatch(r"[+-]?[0-9]+[,.][0-9]+", value):
        return "fractional", None
    return "non_numeric", None


def audit_csv(path: Path) -> dict:
    counts = Counter({key: 0 for key in ("positive", "zero", "negative", "fractional", "non_numeric", "empty")})
    groups = {}
    issues = []
    widths = Counter()
    lengths = Counter()
    row_count = 0
    try:
        with Path(path).open(encoding="utf-8-sig", newline="") as stream:
            reader = csv.reader(stream, delimiter=";", strict=True)
            if next(reader, None) != ["баркод", "остаток"]:
                raise DiagnosticError("invalid_csv_header")
            for record in reader:
                row_count += 1
                line = reader.line_num
                widths[len(record)] += 1
                if len(record) != 2:
                    issues.append({"line": line, "code": "field_count"})
                    continue
                barcode, quantity = record
                lengths[len(barcode)] += 1
                if not barcode or barcode != barcode.strip():
                    issues.append({"line": line, "code": "invalid_barcode"})
                kind, number = quantity_kind(quantity)
                counts[kind] += 1
                if kind not in ("positive", "zero"):
                    issues.append({"line": line, "code": "quantity_" + kind})
                # Only duplicate groups need per-line details; no raw invalid values are emitted.
                if barcode not in groups:
                    groups[barcode] = {"first": (line, number), "value": number if number is not None else quantity,
                                       "duplicates": [], "conflict": False}
                else:
                    group = groups[barcode]
                    group["duplicates"].append((line, number))
                    group["conflict"] |= (number if number is not None else quantity) != group["value"]
    except (OSError, UnicodeError, csv.Error):
        raise DiagnosticError("csv_unreadable_or_malformed") from None
    duplicates = []
    for barcode, group in groups.items():
        if not group["duplicates"]:
            continue
        entries = [group["first"], *group["duplicates"]]
        safe_barcode = barcode if re.fullmatch(r"[0-9]{1,64}", barcode) else "[non-numeric identifier]"
        duplicates.append({"barcode": safe_barcode, "lines": [r[0] for r in entries],
                           "amounts": [r[1] for r in entries], "conflict": group["conflict"]})
        if group["conflict"]:
            issues.append({"lines": [r[0] for r in entries], "code": "duplicate_conflict"})
    return {"schema_version": 1, "rows": row_count, "unique_barcodes": len(groups),
            "quantities": dict(counts), "row_widths": dict(widths), "barcode_lengths": dict(lengths),
            "syntactically_valid_nonnegative_rows": counts["positive"] + counts["zero"],
            "duplicate_groups": duplicates, "issues": issues, "has_errors": bool(issues)}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--path", required=True, type=Path)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    try:
        report = audit_csv(args.path)
    except DiagnosticError as error:
        emit({"status": "error", "code": str(error)})
        return 1
    if args.json:
        emit(report)
    else:
        print(f"rows={report['rows']} unique_barcodes={report['unique_barcodes']} issues={len(report['issues'])}")
    return 2 if report["has_errors"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
