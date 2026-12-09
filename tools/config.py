"""Explicit configuration for local diagnostics, independent of test fixtures."""

import os
import re
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

from tools.safety import DiagnosticError

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_URLS = {
    "content": "https://content-api.essentq.ru",
    "marketplace": "https://marketplace-api.essentq.ru",
    "common": "https://common-api.essentq.ru",
}


def read_env_file(path: Path) -> dict[str, str]:
    """Literal KEY=value only; never execute shell syntax or expand variables."""
    try:
        lines = path.read_text(encoding="utf-8-sig").splitlines()
    except (OSError, UnicodeError):
        raise DiagnosticError("env_file_unreadable") from None
    result = {}
    for line in lines:
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        key, sep, value = line.partition("=")
        key, value = key.strip(), value.strip()
        if not sep or not re.fullmatch(r"[A-Z][A-Z0-9_]*", key) or key in result:
            raise DiagnosticError("invalid_env_assignment")
        if value.startswith(("'", '"')):
            if len(value) < 2 or value[-1] != value[0]:
                raise DiagnosticError("invalid_env_quote")
            value = value[1:-1]
        result[key] = value
    return result


@dataclass(frozen=True)
class Settings:
    root: Path
    stocks_csv: Path | None
    token_file: Path
    urls: dict[str, str]
    warehouse_id: int | None

    def require_working_csv(self) -> Path:
        if self.stocks_csv is None:
            raise DiagnosticError("stocks_csv_path_required")
        fixture_root = (self.root / "tests/fixtures").resolve()
        if self.stocks_csv == fixture_root or fixture_root in self.stocks_csv.parents:
            raise DiagnosticError("test_fixture_is_not_a_working_source")
        return self.stocks_csv


def load_settings(env_file=None, environ=None, root=ROOT) -> Settings:
    root = Path(root).resolve()
    values = read_env_file(Path(env_file)) if env_file is not None else {}
    values.update(os.environ if environ is None else environ)

    def local_path(value):
        path = Path(value)
        return (path if path.is_absolute() else root / path).resolve()

    urls = {}
    for category, default in DEFAULT_URLS.items():
        value = values.get(f"WB_{category.upper()}_BASE_URL", default).rstrip("/")
        try:
            parsed = urlsplit(value)
            allowed_host = urlsplit(default).hostname
            valid = (parsed.scheme == "https" and parsed.hostname == allowed_host
                     and parsed.port in (None, 443) and not parsed.username
                     and not parsed.password and parsed.path == ""
                     and not parsed.query and not parsed.fragment)
        except ValueError:
            valid = False
        if not valid:
            raise DiagnosticError("api_address_outside_training_allowlist")
        urls[category] = value
    warehouse = values.get("WB_WAREHOUSE_ID", "").strip()
    if warehouse and (not re.fullmatch(r"[1-9][0-9]{0,18}", warehouse)):
        raise DiagnosticError("invalid_warehouse_id")
    csv_value = values.get("STOCKS_CSV_PATH", "").strip()
    return Settings(root, local_path(csv_value) if csv_value else None,
                    local_path(values.get("WB_TOKEN_FILE", ".local/secrets/wb-token.md")),
                    urls, int(warehouse) if warehouse else None)
