"""Safe diagnostic output and private credential loading."""

import json
import re
from pathlib import Path

JWT = re.compile(r"eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+")
PRIVATE_KEYS = {"authorization", "token", "password", "secret", "cookie", "set-cookie", "x-client-secret"}


class DiagnosticError(Exception):
    """A public, fixed error code, never a raw remote exception."""


def redact(value, secrets=()):
    if isinstance(value, dict):
        return {
            str(k): "[REDACTED]" if any(part in str(k).lower() for part in PRIVATE_KEYS)
            else redact(v, secrets) for k, v in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [redact(item, secrets) for item in value]
    if isinstance(value, str):
        for secret in secrets:
            if secret:
                value = value.replace(secret, "[REDACTED]")
        value = JWT.sub("[REDACTED]", value)
        return re.sub(r"(?i)\bBearer\s+\S+", "Bearer [REDACTED]", value)
    return value


def emit(value, secrets=()):
    print(json.dumps(redact(value, secrets), ensure_ascii=True, sort_keys=True))


def load_token(path: Path) -> str:
    try:
        text = path.read_text(encoding="utf-8-sig")
    except (OSError, UnicodeError):
        raise DiagnosticError("credential_file_unreadable") from None
    tokens = set(JWT.findall(text))
    if len(tokens) != 1:
        raise DiagnosticError("credential_file_must_contain_one_token")
    return tokens.pop()
