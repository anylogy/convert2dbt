# Local gates for both skills, the same checks as .github/workflows/ci.yml, run offline.
# Each step writes its full output to $(LOG_DIR)/<skill>-<step>.log and prints only the
# failures and the last 30 lines when it fails.
#
#   make quick                     every gate except the test suites (run before a commit or push)
#   make check                     every gate and both full suites; pull request CI runs these
#   make check-infa | check-odi    every gate, one skill
#   make test SKILL=odi K=lookup   targeted pytest (SKILL=infa|odi; K and T are optional;
#                                  tests run on all CPUs, PAR= runs them serially)
#   make lint                      ruff, both skills
#   make wheel                     rebuild a vendored skill wheel only if its source changed
#   make codes                     regenerate references/diagnostic-codes.md
#   make sbom                      regenerate vendor/SBOM.cdx.json and THIRD_PARTY_LICENSES.md
#   make snapshot                  update corpus regression snapshots for both skills
#   make shared                    shared files are identical in both skills
#   make shared-fix FROM=odi       copy the shared files from one skill to the other
#   make version-check             verify VERSION, pyproject.toml, __init__.py, uv.lock, and wheels match
#   make bump V=0.2.0              bump SemVer across both skills and rebuild wheels (or PART=minor)
#   make refresh-runtime           refresh runtime locks in both skills (needs PyPI);
#                                  PKG="a==1.0 b==2.0" updates only those pins
#   make bench SKILL=odi           time pipeline stages offline (ARGS="--estate 0 --repeat 1")

SHELL := /bin/bash
.SHELLFLAGS := -o pipefail -c
.DEFAULT_GOAL := help
export PATH := $(PATH):$(HOME)/.local/bin

SKILLS_DIR := .agents/skills
LOG_DIR ?= .logs
UV := uv run --offline --no-sync
infa := informatica-to-dbt
odi := odi-to-dbt
SKILL ?= odi
K ?=
T ?= tests
PAR ?= -n auto --dist loadfile

define run
@mkdir -p $(LOG_DIR); log=$(abspath $(LOG_DIR))/$(1)-$(2).log; \
printf '%-20s %-10s ' '$(1)' '$(2)'; \
if (cd $(SKILLS_DIR)/$(1) && $(3)) > "$$log" 2>&1; then echo ok; \
else rc=$$?; echo "FAILED (rc=$$rc, $$log)"; \
  grep -E '^(FAILED|ERROR)|error:' "$$log" | head -20; echo '--- last 30 lines'; tail -30 "$$log"; exit $$rc; fi
endef

.PHONY: help quick check check-infa check-odi test lint wheel codes sbom snapshot shared \
	shared-fix version-check bump refresh-runtime bench

help:
	@sed -n '1,21p' Makefile

quick:
	@$(MAKE) --no-print-directory -j2 --output-sync=target shared version-check static-$(infa) static-$(odi)

check: shared version-check check-infa check-odi

check-infa: gates-$(infa)
check-odi: gates-$(odi)

SUMS_CMD = count=0; rc=0; while IFS= read -r -d '' f; do count=$$((count + 1)); (cd "$$(dirname "$$f")" && sha256sum --strict --quiet -c SHA256SUMS) || rc=1; done < <(find vendor -name SHA256SUMS -print0 | sort -z); test "$$count" -gt 0 && exit "$$rc"

static-%:
	$(call run,$*,sums,$(SUMS_CMD))
	$(call run,$*,wheel,python3 ../../../.github/scripts/check_wheel_matches_source.py --offline .)
	$(call run,$*,skill-md,$(UV) python ../../../.github/scripts/third_party/skill-creator/quick_validate.py .)
	$(call run,$*,ruff,$(UV) ruff check src tests scripts)
	$(call run,$*,codes,$(UV) python scripts/gen_diagnostic_codes.py --check)
	$(call run,$*,sbom,python3 scripts/gen_sbom.py --check)

gates-%: static-%
	$(call run,$*,pytest,$(UV) pytest -o addopts= -q -p no:cacheprovider $(PAR))

test:
	$(call run,$($(SKILL)),test,$(UV) pytest -o addopts= -q -p no:cacheprovider $(PAR) $(T) $(if $(K),-k '$(K)'))

lint:
	$(call run,$(infa),ruff,$(UV) ruff check src tests scripts)
	$(call run,$(odi),ruff,$(UV) ruff check src tests scripts)

wheel:
	@for s in $(infa) $(odi); do \
	  d=$(SKILLS_DIR)/$$s; \
	  if [ -d "$$d/vendor/dbt_packages" ]; then \
	    tmp_sums=$$(mktemp); \
	    (cd "$$d/vendor/dbt_packages" && find . -type f ! -name SHA256SUMS | sed 's|^\./||' \
	      | LC_ALL=C sort | xargs -d '\n' sha256sum) > "$$tmp_sums" || { rm -f "$$tmp_sums"; exit 1; }; \
	    mv "$$tmp_sums" "$$d/vendor/dbt_packages/SHA256SUMS"; \
	    (cd "$$d/vendor/dbt_packages" && sha256sum --strict --quiet -c SHA256SUMS) || exit 1; \
	  fi; \
	  rm -f "$$d/vendor/wheels/.gitignore"; \
	  if python3 .github/scripts/check_wheel_matches_source.py --offline "$$d" > /dev/null 2>&1; then \
	    echo "$$s: vendored wheel matches the source"; continue; fi; \
	  pkg=$$(if [ "$$s" = "$(infa)" ]; then echo inf2dbt; else echo odi2dbt; fi); \
	  rm -f "$$d/vendor/wheels/$${pkg}"-*.whl; \
	  (cd "$$d" && uv build --offline --wheel --out-dir vendor/wheels > /dev/null 2>&1) || { rm -f "$$d/vendor/wheels/.gitignore"; echo "$$s: uv build failed"; exit 1; }; \
	  rm -f "$$d/vendor/wheels/.gitignore"; \
	  (cd "$$d/vendor/wheels" && find . -maxdepth 1 -type f ! -name SHA256SUMS ! -name '.*' | sed 's|^\./||' \
	    | LC_ALL=C sort | xargs sha256sum > SHA256SUMS && sha256sum --strict --quiet -c SHA256SUMS) || exit 1; \
	  (cd "$$d" && python3 scripts/gen_sbom.py > /dev/null) || exit 1; \
	  echo "$$s: rebuilt the vendored wheel, SHA256SUMS, and SBOM"; \
	done

codes:
	@for s in $(infa) $(odi); do (cd $(SKILLS_DIR)/$$s && $(UV) python scripts/gen_diagnostic_codes.py) || exit 1; done

sbom:
	@for s in $(infa) $(odi); do (cd $(SKILLS_DIR)/$$s && python3 scripts/gen_sbom.py) || exit 1; done

snapshot:
	$(call run,$(infa),snapshot,UPDATE_SNAPSHOTS=1 $(UV) pytest -o addopts= -q -p no:cacheprovider tests/unit/test_corpus_snapshot.py)
	$(call run,$(odi),snapshot,UPDATE_SNAPSHOTS=1 $(UV) pytest -o addopts= -q -p no:cacheprovider tests/unit/test_corpus_snapshot.py)

shared:
	@python3 .github/scripts/check_shared_files.py && echo "shared files: identical"

shared-fix:
	@python3 .github/scripts/check_shared_files.py --fix-from $($(FROM))

version-check:
	@python3 .github/scripts/bump_version.py --check

bump:
	@python3 .github/scripts/bump_version.py $(if $(V),$(V),$(PART))

refresh-runtime:
	@python3 .github/scripts/refresh_runtime.py $(foreach p,$(PKG),'$(subst ','\'',$(p))')

bench:
	@cd $(SKILLS_DIR)/$($(SKILL)) && $(UV) python \
		../../../.github/scripts/benchmark_pipeline.py --skill $(SKILL) $(ARGS)
