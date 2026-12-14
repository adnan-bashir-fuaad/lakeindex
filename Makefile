SHELL := /bin/bash

include versions.env
export

.PHONY: doctor infra-up infra-down wait-for-services bootstrap bench-seed bench-quick bench-clean

doctor:
	@bash scripts/doctor.sh

infra-up:
	@bash scripts/infra-up.sh

infra-down:
	@bash scripts/infra-down.sh

wait-for-services:
	@bash scripts/wait-for-services.sh

bootstrap:
	@bash scripts/bootstrap.sh

# One-time SF1 materialization + inventory; outside the 30-minute budget.
# Re-running skips tables that already match the profile. RESEED=yes drops and recreates.
bench-seed:
	@bash scripts/bench-seed.sh

bench-quick:
	@echo "not implemented: bench-quick (Phase 7)"

bench-clean:
	@if [ "$(CONFIRM)" != "yes" ]; then \
		echo "refusing: set CONFIRM=yes to clean benchmark-only tables and volumes"; \
		exit 1; \
	fi
	@echo "not implemented: bench-clean (Phase 7)"
