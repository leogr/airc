CARGO ?= cargo
PYTHON ?= python3

.PHONY: check check-test-commands fmt lint test docs-check
check: check-test-commands
	$(MAKE) fmt lint test docs-check

check-test-commands:
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) -m unittest discover -s scripts -p 'test_gnu_lint.py'
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) scripts/gnu_lint.py

fmt:
	$(CARGO) fmt --all -- --check
lint:
	$(CARGO) clippy --locked --all-targets -- -D warnings
test:
	$(CARGO) test --locked --all-targets
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) -m unittest discover -s scripts -p 'test_airc_monitor.py'
docs-check:
	RUSTDOCFLAGS="-D warnings" $(CARGO) doc --locked --no-deps
	$(PYTHON) scripts/check-docs.py
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) -m unittest discover -s scripts -p 'test_check_docs.py'
