#!/usr/bin/env bash
set -euo pipefail

# Scans:
# 1. All tracked Git index blobs (via `git ls-files --stage -z` + `git cat-file blob <sha>`),
#    plus modified working-tree versions if they differ from the index.
# 2. All untracked non-ignored files in the working tree.
# Rejects prohibited runtime/credential artifact paths (including binary SQLite databases)
# and redacts matched values in error diagnostics so CI logs never leak raw secrets.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

PY_BIN="${PYTHON:-python3}"

"$PY_BIN" - <<'PY'
from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path

# Construct patterns without literal self-triggering sequences
RE_TAILSCALE_IP = re.compile(r"\b100\.(?:6[4-9]|[7-9]\d|1[0-1]\d|12[0-7])\.\d{1,3}\.\d{1,3}\b")
RE_TS_NET = re.compile(r"\b[a-zA-Z0-9._-]+\." + r"ts\.net\b", re.IGNORECASE)
RE_EMAIL = re.compile(r"\b([a-zA-Z0-9._%+-]+)@([a-zA-Z0-9.-]+\.[a-zA-Z]{2,})\b")
RE_HOME_PATH = re.compile(r"/(?:" + "home" + "|" + "Users" + r")/([a-zA-Z0-9._-]+)")
RE_PRIVATE_KEY = re.compile("BEGIN " + r"(?:RSA |OPENSSH |EC |ED25519 )?" + "PRIVATE " + "KEY")
SQLITE_MAGIC = b"SQLite format 3\x00"

ALLOWED_CONFIG_PATHS = {
    ".github/ISSUE_TEMPLATE/config.yml",
}
RE_PROHIBITED_ARTIFACT = re.compile(
    r"\.(?:session|db|sqlite3?)(?:-(?:wal|shm|journal))?$",
    re.IGNORECASE,
)

ALLOWED_EMAIL_DOMAINS = {
    "example.com",
    "example.org",
    "example.net",
    "localhost",
    "users.noreply.github.com",
}
ALLOWED_HOME_USERS = {
    "archive",
    "user",
    "example",
    "dev",
    "runner",
    "alice",
    "bob",
    "tele-mess-core",
}


def redact_token(val: str) -> str:
    if len(val) <= 4:
        return "<redacted>"
    return f"{val[:2]}***{val[-2:]}"


def is_allowed_ts_net(domain: str) -> bool:
    d = domain.lower()
    suffix = "example." + "ts.net"
    return d == suffix or d.endswith("." + suffix)


def check_prohibited_path(scope: str, rel: str, violations: list[str]) -> bool:
    norm = rel.replace("\\", "/")
    parts = [p.lower() for p in norm.split("/")]
    base = parts[-1] if parts else ""
    if ".secrets" in parts[:-1]:
        violations.append(f"[prohibited-secret-file] {scope}:{rel}: files under .secrets/ must not be committed")
        return True
    if norm not in ALLOWED_CONFIG_PATHS and (
        base in ("config.yml", "config.yaml", "tele_mess_core.yml", "tele_mess_core.yaml", ".env")
        or (base.startswith(".env.") and not base.endswith(".example"))
    ):
        violations.append(f"[prohibited-config-file] {scope}:{rel}: runtime config/env file must not be committed")
        return True
    if RE_PROHIBITED_ARTIFACT.search(base) or base.endswith(".log"):
        violations.append(f"[prohibited-runtime-artifact] {scope}:{rel}: session, log, or SQLite database file must not be committed")
        return True
    return False


def scan_bytes(label: str, raw: bytes, violations: list[str]) -> bool:
    if raw.startswith(SQLITE_MAGIC):
        violations.append(f"[sqlite-binary] {label}: binary SQLite database header detected")
        return True
    if b"\x00" in raw:
        return False
    text = raw.decode("utf-8", errors="replace")
    for lineno, line in enumerate(text.splitlines(), 1):
        for m in RE_TAILSCALE_IP.finditer(line):
            octets = m.group(0).split(".")
            violations.append(f"[tailscale-ip] {label}:{lineno}: {octets[0]}.{octets[1]}.x.x")
        for m in RE_TS_NET.finditer(line):
            val = m.group(0)
            if not is_allowed_ts_net(val):
                violations.append(f"[ts-net-domain] {label}:{lineno}: {redact_token(val.split('.')[0])}.ts.net")
        for m in RE_EMAIL.finditer(line):
            local_part, domain = m.group(1), m.group(2).lower()
            if domain not in ALLOWED_EMAIL_DOMAINS:
                violations.append(f"[personal-email] {label}:{lineno}: {redact_token(local_part)}@{redact_token(domain)}")
        for m in RE_HOME_PATH.finditer(line):
            user = m.group(1)
            if user not in ALLOWED_HOME_USERS:
                violations.append(f"[personal-home-path] {label}:{lineno}: /<home>/{redact_token(user)}")
        for m in RE_PRIVATE_KEY.finditer(line):
            violations.append(f"[private-key] {label}:{lineno}: <redacted private key header>")
    return True


violations: list[str] = []
scanned = 0

# 1. Scan exact staged Git index blobs for every tracked file
stage_res = subprocess.run(["git", "ls-files", "--stage", "-z"], stdout=subprocess.PIPE, check=True)
tracked_paths: set[str] = set()
for entry in stage_res.stdout.split(b"\x00"):
    if not entry:
        continue
    meta, _, path_bytes = entry.partition(b"\t")
    parts = meta.decode("ascii").split()
    if len(parts) < 2:
        continue
    mode, blob_sha = parts[0], parts[1]
    if mode == "160000":
        continue
    rel = path_bytes.decode("utf-8", errors="surrogateescape")
    tracked_paths.add(rel)
    if check_prohibited_path("index", rel, violations):
        continue
    blob = subprocess.run(["git", "cat-file", "blob", blob_sha], stdout=subprocess.PIPE, check=True).stdout
    if scan_bytes(f"index:{rel}", blob, violations):
        scanned += 1
    p = Path(rel)
    if p.is_file() and not p.is_symlink():
        wt_raw = p.read_bytes()
        if wt_raw != blob:
            scan_bytes(f"worktree:{rel}", wt_raw, violations)

# 2. Scan untracked non-ignored working-tree files
untracked_res = subprocess.run(
    ["git", "ls-files", "-z", "--others", "--exclude-standard"],
    stdout=subprocess.PIPE,
    check=True,
)
for entry in untracked_res.stdout.split(b"\x00"):
    if not entry:
        continue
    rel = entry.decode("utf-8", errors="surrogateescape")
    if rel in tracked_paths:
        continue
    if check_prohibited_path("untracked", rel, violations):
        continue
    p = Path(rel)
    if not p.is_file() or p.is_symlink():
        continue
    if scan_bytes(f"untracked:{rel}", p.read_bytes(), violations):
        scanned += 1

if violations:
    print("PRIVACY CHECK FAILED:", file=sys.stderr)
    for v in violations:
        print(" ", v, file=sys.stderr)
    sys.exit(1)

print(f"check-privacy: OK ({scanned} index/untracked files scanned)")
PY
