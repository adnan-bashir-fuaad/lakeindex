SHELL := /bin/bash

include versions.env
export

.PHONY: doctor infra-up infra-down wait-for-services bootstrap bench-seed bench-quick bench-clean paper slides slides-short slides-handout slides-lint slides-script paper-smoke paper-clean paper-experiments paper-sf10 paper-taxi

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
	@ARGS='$(ARGS)' bash scripts/bench-quick.sh

bench-clean:
	@if [ "$(CONFIRM)" != "yes" ]; then \
		echo "refusing: set CONFIRM=yes to clean benchmark-only tables and volumes"; \
		exit 1; \
	fi
	@echo "not implemented: bench-clean (Phase 7)"

# --- research paper (Phase R; contract: paper/BRIEF.md; TeX Live, PLAN D37) ---
paper:
	@bash scripts/build-tex.sh paper/main.tex

slides:
	@bash scripts/build-tex.sh presentation/slides.tex

slides-short:
	@bash scripts/build-tex.sh presentation/slides-short.tex

slides-handout:
	@bash scripts/build-tex.sh presentation/slides-handout.tex

slides-lint:
	@bash scripts/slides-lint.sh

slides-script:
	@bash scripts/slides-script.sh

paper-smoke:
	@bash scripts/build-tex.sh paper/smoke/tikz.tex
	@bash scripts/build-tex.sh paper/smoke/pgfplots.tex
	@bash scripts/build-tex.sh paper/smoke/citations.tex
	@bash scripts/build-tex.sh paper/smoke/beamer.tex

paper-clean:
	@find paper presentation \( -name '*.aux' -o -name '*.log' -o -name '*.bbl' -o -name '*.blg' \
		-o -name '*.out' -o -name '*.toc' -o -name '*.nav' -o -name '*.snm' -o -name '*.vrb' \
		-o -name '*.synctex.gz' -o -name '*.pdf' \) -delete

# Phase R experiments: SF1 pilot scans + writer study (needs infra up + bench-seed; see REPRODUCE.md).
paper-experiments:
	@bash scripts/paper-experiments.sh

# Phase R gap: SF10 metadata-only pruning analysis (long job; see REPRODUCE.md).
paper-sf10:
	@bash scripts/paper-sf10.sh

# Phase R gap: NYC TLC Yellow Taxi real-dataset sweep (downloads 2 monthly files; REPRODUCE.md).
paper-taxi:
	@bash scripts/paper-taxi.sh
