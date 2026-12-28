# tele-mess-core Documentation Index

All active operational guides, generated API artifacts, parked design reserves, and historical roadmaps live under `docs/` and follow public-repository sanitization rules (see root [AGENTS.md](../AGENTS.md)).

## Steering & Document Precedence

1. **[../FOCUS.md](../FOCUS.md)** — Active direction and `Now / Keep / Parked` priorities.
2. **Root & Domain `AGENTS.md` files** — Operational rules scoped by directory ([../AGENTS.md](../AGENTS.md), [../src/tele_mess_core/archive/AGENTS.md](../src/tele_mess_core/archive/AGENTS.md), [../src/tele_mess_core/telegram/AGENTS.md](../src/tele_mess_core/telegram/AGENTS.md), [../src/tele_mess_core/server/AGENTS.md](../src/tele_mess_core/server/AGENTS.md)).
3. **`docs/active/`** — Authoritative operational guides currently in force.
4. **Generated root API references** — `api.md`, `api-agent.md`, and `openapi.json` (generated from `src/tele_mess_core/server/contracts.py`; verify with `make check-docs`).
5. **`docs/parked/`** — Validated design reserves intentionally frozen under [../FOCUS.md](../FOCUS.md). Do not implement without pivoting focus first.
6. **`docs/archive/`** — Historical roadmaps and superseded plans kept for provenance only.

## Active Guides (`active/`)

| Document | Scope |
|---|---|
| [product-direction.md](active/product-direction.md) | Product boundaries, single-owner scope, and architectural principles |
| [local-mode.md](active/local-mode.md) | Local workspace discovery, macOS defaults, and `run-local` runtime boundaries |
| [server-mode.md](active/server-mode.md) | Long-running Linux/systemd deployment, token auth, and client sync |
| [daily-packaging.md](active/daily-packaging.md) | Daily packaging, Codex analysis, message points, OpenAI fallback, durable jobs, and delivery |
| [mcp.md](active/mcp.md) | Read-only `POST /mcp` tools, `server.mcp_token` isolation, and client configuration |
| [releasing.md](active/releasing.md) | Tag validation, CI reuse, and PyPI Trusted Publishing |

## Generated API Artifacts (Root `docs/`)

These files stay at their exact root `docs/` paths because runtime endpoints and tools reference them directly. Never edit them by hand — run `make gen-docs` after editing `src/tele_mess_core/server/contracts.py`.

| Artifact | Scope |
|---|---|
| [api.md](api.md) | Human-readable HTTP API reference (also served at `GET /docs/api.md`) |
| [api-agent.md](api-agent.md) | Quick HTTP API lookup notes for agents |
| [openapi.json](openapi.json) | OpenAPI 3.1 snapshot for tooling (also served at `GET /openapi.json`) |

## Parked Design Reserves (`parked/`)

| Document | Scope & Current Boundary |
|---|---|
| [cloud-media-and-multi-day-threads.md](parked/cloud-media-and-multi-day-threads.md) | External R2/S3/Google Drive media offloading, multi-day cross-package topic state machines, and multi-tenant hosted auth (all parked under [../FOCUS.md](../FOCUS.md)) |

## Historical Archive (`archive/`)

| Document | Notes |
|---|---|
| [roadmap-v0.3.md](archive/roadmap-v0.3.md) | Former root `ROADMAP.md` capturing the v0.3 near-term roadmap and community baseline |

## Live Console UI Review (`?preview=1`)

To inspect the built-in management console UI without connecting to a live Telegram account or backend database, open `/console?preview=1` on a running local server (for example, `http://127.0.0.1:8765/console?preview=1`), or render the assembled single-file HTML bundle offline via `PYTHONPATH=src python3 -c "from pathlib import Path; from tele_mess_core.server.console import console_html; Path('/tmp/console-preview.html').write_text(console_html(), encoding='utf-8')"` and open `file:///tmp/console-preview.html?preview=1` in a browser.
