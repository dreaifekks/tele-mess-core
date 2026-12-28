# dreaifekks/tele-mess-core

Single-owner, multi-account local-first and self-hosted Telegram archive core (`github.com/dreaifekks/tele-mess-core`, Apache-2.0, default branch `master`, Python `>=3.11`).

Read **[FOCUS.md](FOCUS.md)** first for current priorities (`Now / Keep / Parked`) and conflict precedence, and check **[docs/README.md](docs/README.md)** (`docs/active/` vs `docs/parked/` vs `docs/archive/`) before changing schemas, runtime behavior, API contracts, or release tooling.

`CLAUDE.md` and `AGENT.md` at the repository root symlink to this file so all agents read the same canonical instructions (`contracts.py` still reports `"agent_doc": "AGENT.md"`).

## Domain Guidance (Read When Working in That Area)

- **SQLite Archive, Migrations & Maintenance (`src/tele_mess_core/archive/`)**: Read **[src/tele_mess_core/archive/AGENTS.md](src/tele_mess_core/archive/AGENTS.md)** (Schema v23, monotonic `event_seq` sync, per-thread connections + `RLock`, `flock` maintenance lock, compaction, media queues, and `_storage_test_fixtures.py`).
- **Telegram Ingestion, Auth & Delivery (`src/tele_mess_core/telegram/`)**: Read **[src/tele_mess_core/telegram/AGENTS.md](src/tele_mess_core/telegram/AGENTS.md)** (lazy `telethon` import isolation, account lifecycle fencing, discovery, backfill/media queues, summary delivery, and `_telegram_test_fixtures.py`).
- **HTTP API, Contracts, MCP, Console & Daily Pipeline (`src/tele_mess_core/server/` & `daily*.py`)**: Read **[src/tele_mess_core/server/AGENTS.md](src/tele_mess_core/server/AGENTS.md)** (`contracts.py` single source of truth, `API_CONTRACT_HASH`, read-only `/mcp` & `mcp_token` isolation, `console.html` + `?preview=1`, daily packaging/Codex/OpenAI fallback, and `_daily_test_fixtures.py`).

## Runtime Modes

- `run-server`: owns Telegram ingestion, durable daily jobs, and the HTTP API including `/console` (compatible with systemd deployments).
- `run-local`: owns Telegram ingestion and durable daily jobs without opening an HTTP listener unless `--web` is passed.
- `run-telegram`: ingestion-only debugging mode.
- `serve-api`: HTTP API plus background daily worker debugging mode.
- Workspace discovery lives in `src/tele_mess_core/runtime_paths.py`. Never use process-wide `chdir()`; resolve managed paths against `AppConfig.workspace_dir`. Inspect effective non-secret paths without initializing SQLite via `tele-mess-core paths`.

## Commands

```sh
make check              # full gate: check-privacy, check-test-health, check-attribution, check-docs, compile, test
make test               # pytest -n auto --dist=worksteal tests (falls back to unittest discover -s tests)
make test-fast          # pytest -n auto --dist=worksteal -q tests
make gen-docs           # regenerate docs/api.md, docs/api-agent.md, docs/openapi.json from contracts.py
make check-docs         # verify generated API docs match contracts.py
make compile            # python -m compileall -q src tests
make check-privacy      # scan index blobs, modified worktree, and untracked files for leaks
make check-test-health  # enforce 0-exemption line ceilings, anti-cement rules, and test count floor
make check-attribution  # reject AI assistant names in git author, committer, or Co-authored-by trailers
make build              # build sdist and wheel via python -m build
```

## Companion Client Seam

Companion desktop/web clients (such as `tele-mess-end`) integrate strictly over the public HTTP contract:

- **Incremental message sync**: `GET /sync/messages` driven by monotonic `event_seq` cursors.
- **Contract discovery**: `GET /manage/api-manifest` exposing `API_CONTRACT_VERSION`, `API_CONTRACT_HASH`, and endpoint metadata.
- **Read-only agent queries**: `POST /mcp` accepting `server.mcp_token` (or `server.token`), strictly isolated from management/write endpoints.

## API Contract Workflow

`src/tele_mess_core/server/contracts.py` is the source of truth for HTTP endpoint shape:

1. Update `src/tele_mess_core/server/contracts.py` (and `contracts_schemas.py` / `contracts_docs.py` if needed).
2. Update the handler in `src/tele_mess_core/server/api.py` (or `api_management.py` / `api_presenters.py`).
3. Update the built-in console (`console.html`, `console_app.js`, `console_preview.js`) if it consumes the changed data.
4. Run `make gen-docs` and `make check-docs`.

Generated root API artifacts stay at `docs/api.md`, `docs/api-agent.md`, and `docs/openapi.json` (served at runtime by `/docs/api.md` and `/openapi.json`).

## Public Repo Hygiene & Testing Discipline

- **Secrets & privacy (Apache-2.0)**: Every commit MUST pass `make check-privacy` and `make check-attribution`. Never commit `config.yml`, Telegram `.session` files, SQLite archives, downloaded media, API tokens, phone numbers, login codes, 2FA passwords, Tailscale CGNAT IPs, non-example `*.ts.net` domains, personal emails, personal `/Users/<user>` or `/home/<user>` paths, or private keys.
- **Clean human attribution**: Follow Conventional Commits (`feat`, `fix`, `refactor`, `docs`, `chore`). Never add AI assistant names in Git author, committer, or `Co-authored-by` trailers.
- **0-exemption ratchets (`scripts/check-test-health.sh`)**:
  - Production files under `src/` (`.py`, `.sql`, `.html`, `.js`): `<= 1,200` lines.
  - Test files under `tests/` (`.py`): `<= 1,500` lines.
  - No ticket/phase/round-numbered fragment filenames or `test_b*`/`test_issue*`/`test_bug*`/`test_pr*` methods.
  - No `read_text`/`open`/`inspect.getsource` scans of `src/tele_mess_core/**/*.py` in tests (allowed only for `archive/schema.sql` DDL and `server/console_preview.js` Node runtime execution).
  - No `from tests.` / `import tests.` inside `tests/*.py` so `python -m unittest discover -s tests` works directly.
  - Test count floor: `>= 395` `def test_*` methods across `tests/test_*.py`.
- **Behavioral assertions over cement**: Assert HTTP/SQLite contracts, state transitions, and invariants rather than prompt prose literals, internal line numbers, or source-code text.

## Outcome-Complete Execution Discipline

- Resolve drift and stale assumptions directly toward `FOCUS.md` and `docs/active/` — do not add speculative compatibility shims, multi-tenant layers, or defensive wrappers for impossible single-owner states.
- Run `make check` before finishing changes, and inspect `/console?preview=1` when modifying built-in console UI or preview fixtures.
- Never run `git push`, create release tags, publish packages, or touch live server instances without explicit user instruction. Keep default branch `master`.
