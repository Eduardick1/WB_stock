"""Local source, instruction, Git exclusion and secret-boundary checks."""

import argparse
import contextlib
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import tempfile
from pathlib import Path

from tools.config import ROOT
from tools.safety import JWT, emit

SKILLS = ("wb-contract-check", "sync-failure-repro", "fluid-layout-check")
EXCLUDED_SAMPLES = (".local/secrets/wb-token.md", "data.md", "data(1).md", "nested/data.md",
                    "nested/data(1).md", ".env", ".env.local", "nested/.env", "nested/.env.production",
                    "working.db", "working.db-wal", "nested/working.sqlite3", "working.sqlite3-shm",
                    "service.log", "nested/service.log.1", "logs/current.txt")


@contextlib.contextmanager
def temporary_workspace():
    with tempfile.TemporaryDirectory(prefix="wb-project-check-") as name:
        path = Path(name).resolve()
        # Cleanup is confined to this explicitly created temporary directory.
        assert path.parent == Path(tempfile.gettempdir()).resolve()
        assert path.name.startswith("wb-project-check-")
        yield path


def run(command, cwd, **kwargs):
    return subprocess.run(command, cwd=cwd, capture_output=True, text=True, encoding="utf-8",
                          errors="replace", timeout=kwargs.pop("timeout", 20), **kwargs)


def check_git_patterns(root=ROOT):
    with temporary_workspace() as sandbox:
        shutil.copyfile(root / ".gitignore", sandbox / ".gitignore")
        if run(["git", "init", "--quiet"], sandbox).returncode:
            return False
        for sample in EXCLUDED_SAMPLES:
            path = sandbox / sample
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("SYNTHETIC_CANARY", encoding="utf-8")
            if run(["git", "check-ignore", "--no-index", "-q", "--", sample], sandbox).returncode != 0:
                return False
        for sample in (".env.example", "docs/source/brief.md", "tests/fixtures/source/stocks.csv"):
            path = sandbox / sample
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("SAFE_PUBLIC_CANARY", encoding="utf-8")
            if run(["git", "check-ignore", "--no-index", "-q", "--", sample], sandbox).returncode != 1:
                return False
        # Dry run, only synthetic files, no real project index or secret is touched.
        staged = run(["git", "add", "--dry-run", "--all"], sandbox)
        return staged.returncode == 0 and all("'" + p + "'" not in staged.stdout for p in EXCLUDED_SAMPLES)


def check_acl(root=ROOT):
    secret = root / ".local/secrets/wb-token.md"
    if not secret.exists():
        return True, "not_configured"
    targets = [secret.parent, secret]
    if os.name != "nt":
        ok = all(p.stat().st_uid == os.getuid() and stat.S_IMODE(p.stat().st_mode) == mode
                 for p, mode in zip(targets, (0o700, 0o600)))
        return ok, "posix_permissions"
    script = r"""
$ErrorActionPreference = 'Stop'
$me = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
$trusted = @($me, 'S-1-5-18')
foreach ($path in ($env:WB_ACL_TARGETS | ConvertFrom-Json)) {
    $acl = Get-Acl -LiteralPath $path
    if (-not $acl.AreAccessRulesProtected) { exit 1 }
    if ($acl.GetOwner([Security.Principal.SecurityIdentifier]).Value -ne $me) { exit 1 }
    $rules = $acl.GetAccessRules($true, $true, [Security.Principal.SecurityIdentifier])
    foreach ($rule in $rules) {
        if ($rule.IdentityReference.Value -notin $trusted) { exit 1 }
        if ($rule.AccessControlType -ne 'Allow') { exit 1 }
    }
    foreach ($sid in $trusted) {
        if (@($rules | Where-Object { $_.IdentityReference.Value -eq $sid -and $_.FileSystemRights -eq 'FullControl' }).Count -ne 1) { exit 1 }
    }
}
exit 0
"""
    env = dict(os.environ, WB_ACL_TARGETS=json.dumps([str(p) for p in targets]))
    result = run(["powershell", "-NoProfile", "-NonInteractive", "-Command", script], root, env=env)
    return result.returncode == 0, "ntfs_current_user_and_system"


def check_skills(root=ROOT):
    for name in SKILLS:
        path = root / ".agents/skills" / name / "SKILL.md"
        text = path.read_text(encoding="utf-8")
        match = re.match(r"\A---\n(.*?)\n---\n", text, re.S)
        if not match:
            return False
        fields = {}
        for line in match[1].splitlines():
            key, sep, value = line.partition(":")
            if not sep or key in fields:
                return False
            # Our deliberately simple frontmatter uses JSON-quoted YAML scalars.
            fields[key] = json.loads(value.strip())
        if (set(fields) != {"name", "description"} or fields["name"] != name
                or not isinstance(fields["description"], str) or not fields["description"].strip()):
            return False
    return True


def check_links(root=ROOT):
    documents = [root / name for name in ("AGENTS.md", "MEMORY.md", "README.md", "docs/PROJECT.md")]
    documents += [root / ".agents/skills" / name / "SKILL.md" for name in SKILLS]
    for document in documents:
        text = document.read_text(encoding="utf-8")
        for target in re.findall(r"\[[^\]]+\]\(([^)]+)\)", text):
            if target.startswith(("https://", "http://")):
                continue
            path, _, anchor = target.partition("#")
            destination = (document.parent / path).resolve() if path else document
            if not destination.is_file() or root.resolve() not in destination.parents:
                return False
            if anchor and not re.search(r'<a\s+id=[\"\x27]' + re.escape(anchor) + r'[\"\x27]',
                                        destination.read_text(encoding="utf-8")):
                return False
    return True


def check_sources(root=ROOT):
    manifest = json.loads((root / "docs/source/manifest.json").read_text(encoding="utf-8"))
    for source in manifest["files"]:
        path = (root / source["path"]).resolve()
        if root.resolve() not in path.parents:
            return False
        with path.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != source["sha256"]:
                return False
    return not any((root / p).exists() for p in ("stocks.csv", "stocks(1).csv", "data.md", "data(1).md", "ЗАДАНИЕ.md", "ЗАДАНИЕ(1).md"))


def check_public_secrets(root=ROOT):
    private = root / ".local/secrets/wb-token.md"
    secret_values = JWT.findall(private.read_text(encoding="utf-8-sig")) if private.exists() else []
    files = run(["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"], root)
    if files.returncode:
        return False
    for relative in files.stdout.split("\0"):
        if not relative:
            continue
        path = root / relative
        if path.is_symlink() or not path.is_file() or root.resolve() not in path.resolve().parents:
            return False
        text = path.read_bytes().decode("utf-8", errors="ignore")
        if any(value in text for value in secret_values) or JWT.search(text):
            return False
    tracked = run(["git", "ls-files", "-z"], root)
    for path in tracked.stdout.split("\0"):
        if path and run(["git", "check-ignore", "--no-index", "-q", "--", path], root).returncode == 0:
            return False
    # Filename history only: never invoke a content diff on a credential.
    head = run(["git", "rev-parse", "--verify", "HEAD"], root)
    if head.returncode == 0:
        history = run(["git", "log", "--all", "--format=", "--name-only", "--", "data.md", "data(1).md", ".local/secrets"], root)
        if history.returncode or history.stdout.strip():
            return False
    return tracked.returncode == 0


def docker_context_check(root=ROOT):
    if not shutil.which("docker"):
        return "unavailable"
    if run(["docker", "version", "--format", "{{.Server.Version}}"], root).returncode:
        return "unavailable"
    with temporary_workspace() as sandbox:
        context = sandbox / "context"
        context.mkdir()
        shutil.copyfile(root / ".dockerignore", context / ".dockerignore")
        (context / "Dockerfile").write_text("FROM scratch\nCOPY . /\n", encoding="utf-8")
        for sample in (*EXCLUDED_SAMPLES, ".env.example", "tests/fixtures/source/stocks.csv"):
            path = context / sample
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("SYNTHETIC_CANARY", encoding="utf-8")
        exported = sandbox / "exported"
        result = run(["docker", "build", "--output", f"type=local,dest={exported}", str(context)], sandbox, timeout=120)
        if result.returncode:
            return "failed"
        ok = not any((exported / sample).exists() for sample in EXCLUDED_SAMPLES)
        ok &= (exported / ".env.example").is_file() and (exported / "tests/fixtures/source/stocks.csv").is_file()
        return "passed" if ok else "failed"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--feature", choices=("contract", "sync", "fluid"))
    parser.add_argument("--docker-context", action="store_true")
    args = parser.parse_args(argv)
    checks = {}
    operations = {"sources": check_sources, "git_ignore_canaries": check_git_patterns,
                  "public_files_and_git_history": check_public_secrets,
                  "skill_frontmatter": check_skills, "local_links": check_links}
    for name, operation in operations.items():
        try:
            checks[name] = {"ok": operation()}
        except (OSError, ValueError, KeyError, subprocess.SubprocessError):
            checks[name] = {"ok": False, "code": "check_failed"}
    try:
        ok, mode = check_acl()
        checks["secret_acl"] = {"ok": ok, "mode": mode}
    except (OSError, ValueError, subprocess.SubprocessError):
        checks["secret_acl"] = {"ok": False, "code": "check_failed"}
    docker_text = (ROOT / ".dockerignore").read_text(encoding="utf-8")
    checks["docker_static_rules"] = {"ok": all(p in docker_text.splitlines() for p in
        (".local", "**/data.md", "**/data(1).md", "**/.env.*", "!.env.example", "**/*.db", "**/*.log")),
        "evidence": "required_patterns_only_not_docker_engine"}
    features = {"contract": "offline_examples_available", "sync": "csv_validation_only", "fluid": "not_implemented"}
    result = {"status": "ok" if all(c["ok"] for c in checks.values()) else "failed", "checks": checks, "features": features}
    code = 0 if result["status"] == "ok" else 1
    if args.feature:
        result["requested_feature"] = {"name": args.feature, "status": features[args.feature]}
        if code == 0 and args.feature in ("sync", "fluid"):
            code = 2
    if args.docker_context:
        try:
            docker = docker_context_check()
        except (OSError, subprocess.SubprocessError):
            docker = "failed"
        result["docker_context"] = docker
        if code == 0 and docker != "passed":
            code = 2 if docker == "unavailable" else 1
    emit(result)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
