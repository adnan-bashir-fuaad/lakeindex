SHELL := /bin/bash

.PHONY: doctor infra-up infra-down bench-seed bench-quick bench-clean

doctor:
	@bash scripts/doctor.sh

infra-up:
	@echo "not implemented: infra-up (Phase 0b)"

infra-down:
	@echo "not implemented: infra-down (Phase 0b)"

bench-seed:
	@echo "not implemented: bench-seed (Phase 1)"

bench-quick:
	@echo "not implemented: bench-quick (Phase 7)"

bench-clean:
	@if [ "$(CONFIRM)" != "yes" ]; then \
		echo "refusing: set CONFIRM=yes to clean benchmark-only tables and volumes"; \
		exit 1; \
	fi
	@echo "not implemented: bench-clean (Phase 7)"
