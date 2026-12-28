SHELL := /usr/bin/env bash
.PHONY: check test test-fast gen-docs check-docs compile check-privacy check-test-health check-attribution build

PYTHON ?= $(shell if [ -x .venv/bin/python ]; then echo .venv/bin/python; elif command -v python3 >/dev/null 2>&1; then echo python3; else echo python; fi)
DEFAULT_BASE := origin/master
BASE ?= $(DEFAULT_BASE)
TIP ?= HEAD

check: check-privacy check-test-health check-attribution check-docs compile test

test:
	@if $(PYTHON) -c "import pytest, xdist" >/dev/null 2>&1; then \
		PYTHONPATH=src $(PYTHON) -m pytest -n auto --dist=worksteal tests; \
	elif $(PYTHON) -c "import pytest" >/dev/null 2>&1; then \
		PYTHONPATH=src $(PYTHON) -m pytest tests; \
	else \
		PYTHONPATH=src $(PYTHON) -m unittest discover -s tests -v; \
	fi

test-fast:
	PYTHONPATH=src $(PYTHON) -m pytest -n auto --dist=worksteal -q tests

gen-docs:
	PYTHONPATH=src $(PYTHON) -m tele_mess_core generate-api-docs

check-docs:
	PYTHONPATH=src $(PYTHON) -m tele_mess_core generate-api-docs --check

compile:
	$(PYTHON) -m compileall -q src tests

check-privacy:
	@PYTHON="$(PYTHON)" bash scripts/check-privacy.sh

check-test-health:
	@PYTHON="$(PYTHON)" bash scripts/check-test-health.sh

check-attribution:
	@base="$(BASE)"; \
	base_origin="$(origin BASE)"; \
	if ! git rev-parse --verify --quiet "$$base^{commit}" >/dev/null 2>&1; then \
		if [ "$$base_origin" = "file" ] && git rev-parse --verify --quiet "master^{commit}" >/dev/null 2>&1; then \
			base="master"; \
		elif [ "$$base_origin" = "file" ]; then \
			echo "check-attribution: SKIP (default base $(DEFAULT_BASE) not present locally)"; \
			exit 0; \
		else \
			echo "check-attribution: ERROR: explicit BASE '$$base' cannot be resolved" >&2; \
			exit 2; \
		fi; \
	fi; \
	$(PYTHON) scripts/check-attribution.py "$$base" "$(TIP)"

build:
	$(PYTHON) -m build
