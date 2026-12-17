# Additive targets; do not replace the tested M1 Makefile.
PY ?= .venv/bin/python
RUN ?= runs/demo-m2
NAMESPACE ?= demo-m2
METERS ?= 1000
DAYS ?= 30
SEED ?= 42
START ?= 2026-12-16T10:00:00Z
SPEED ?= 180
.PHONY: prepare verify live canonical audit astra test status
prepare:
	$(PY) -m simulator prepare --run-dir "$(RUN)" --namespace "$(NAMESPACE)" --meters $(METERS) --days $(DAYS) --seed $(SEED) --start "$(START)"
verify:
	$(PY) -m simulator verify --run-dir "$(RUN)"
live:
	$(PY) -m simulator run --run-dir "$(RUN)" --speed $(SPEED)
canonical:
	$(PY) -m simulator run --run-dir "$(RUN)" --speed $(SPEED) --intervals 9 --plan scenarios/canonical-demo.json
audit:
	$(PY) -m simulator verify-kafka --run-dir "$(RUN)"
astra:
	$(PY) -m simulator seed-astra --run-dir "$(RUN)"
test:
	$(PY) -m unittest discover -s tests -p 'test_m2*.py' -v
status:
	$(PY) -m simulator status --run-dir "$(RUN)"
