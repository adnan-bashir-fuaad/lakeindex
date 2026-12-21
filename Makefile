# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0

SHELL := /bin/bash

include versions.env
export

.PHONY: doctor infra-up infra-down wait-for-services bootstrap bench-seed bench-quick bench-clean package docker paper whitepaper slides slides-short slides-handout slides-notes slides-lint slides-script paper-smoke paper-clean paper-experiments paper-sf10 paper-taxi figures-check license-check index-experiment wide-sensitivity bench-agentic bench-agentic-real

AGENTIC_WORKLOAD ?= bench/agentic/agentic-workload.json
REAL_AGENTIC_WORKLOAD ?= bench/agentic/real-datasets.json
LAKEINDEX_IMAGE ?= lakeindex:$(LAKEINDEX_VERSION)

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

# SPDX headers, dependency license screen and REUSE completeness (Phase L).
license-check:
	@bash scripts/license-check.sh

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

# --- shared generated evidence (paper, white paper, slides and video) ---
evidence:
	@sbt -batch 'research/runMain lakeindex.research.paper.NumbersGenMain --data paper/data --evidence evidence'

artifacts-check: evidence
	@git diff --exit-code -- evidence/numbers.tex evidence/numbers.json
	@./scripts/check-artifacts.sh

# --- research paper (Phase R; contract: paper/BRIEF.md; TeX Live, PLAN D37) ---
paper:
	@bash scripts/build-tex.sh paper/main.tex

whitepaper:
	@bash scripts/build-tex.sh whitepaper/main.tex

slides:
	@bash scripts/build-tex.sh presentation/slides.tex

slides-short:
	@bash scripts/build-tex.sh presentation/slides-short.tex

slides-handout:
	@bash scripts/build-tex.sh presentation/slides-handout.tex

# Phase F (F1.2): speaker-notes-only PDF from the same deck (requested in the diagram task;
# not in the Phase 0a contract, added instead of substituting slides-handout).
slides-notes:
	@bash scripts/build-tex.sh presentation/slides-notes.tex

slides-lint:
	@bash scripts/slides-lint.sh

slides-script:
	@bash scripts/slides-script.sh

# Phase F: audit every TikZ figure of the deck (standalone 16:9, PNG renders, log/overlap/
# edge/source-lint checks) and the full deck's text overlaps. See PLAN.md Phase F.
figures-check:
	@perl scripts/figures-check.pl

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

# Phase 8: local, no-infrastructure sidecar index experiment (not the 30-min bench contract).
index-experiment:
	@sbt -batch 'research/runMain lakeindex.research.pilot.IndexExperimentMain $(ARGS)'

# Phase 8.8b: local wide-table point-projection fixture (not the 30-min bench contract).
wide-sensitivity:
	@sbt -batch 'research/runMain lakeindex.research.pilot.WideTableSensitivityMain $(ARGS)'

# Agentic evaluation profile (separate from the 30-minute bench-quick contract).
bench-agentic:
	@sbt -batch 'benchmark/runMain lakeindex.benchmark.agentic.AgenticEvaluationMain --workload $(AGENTIC_WORKLOAD) $(ARGS)'

# Real-dataset agentic evaluation profile (Phase 8.8; needs live infra + restored/registered tables).
bench-agentic-real:
	@if [ -f .env ]; then set -a; . ./.env; set +a; fi; sbt -batch 'benchmark/runMain lakeindex.benchmark.agentic.RealDatasetAgenticMain --workload $(REAL_AGENTIC_WORKLOAD) $(ARGS)'

# Phase P packaging: Spark assembly JAR + Spark-free CLI image staging.
package:
	@sbt -batch maintenanceSpark/assembly controlPlane/imageStage
	@echo "assembly: modules/lakeindex-maintenance-spark/target/scala-2.13/lakeindex-maintenance-spark_2.13-$(LAKEINDEX_VERSION)-assembly.jar"

# Phase P: local image build (multi-stage; host architecture only).
docker:
	@docker build --build-arg VERSION=$(LAKEINDEX_VERSION) \
		--build-arg REVISION=$$(git rev-parse --short HEAD 2>/dev/null || echo unknown) \
		--build-arg JDK_BASE_IMAGE=$(JDK_BASE_IMAGE) \
		--build-arg JRE_BASE_IMAGE=$(JRE_BASE_IMAGE) \
		-t $(LAKEINDEX_IMAGE) .
	@echo "image: $(LAKEINDEX_IMAGE)"
