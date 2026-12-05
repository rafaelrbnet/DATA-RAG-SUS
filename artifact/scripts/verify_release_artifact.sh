#!/usr/bin/env bash
# Verify Zenodo Code Availability deposit layout (RCS pattern adapted).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

fail=0
need() {
  if [[ ! -e "$1" ]]; then
    echo "MISSING: $1" >&2
    fail=1
  else
    echo "OK: $1"
  fi
}

echo "== Root metadata =="
need "../.zenodo.json"
need "../CITATION.cff"
need "LICENSE"
need "README.md"
need "CHANGELOG.md"
need "ZENODO_RELEASE.md"
need "ARTIFACT_EVALUATION.md"
need "FIGURE_STANDARD.md"
need "REPRODUCE.md"
need "SHA256SUMS"
need "requirements-python.txt"
need ".gitignore"

echo "== Publication figures =="
for n in 1 2 3 4 5; do
  need "results/publication/figures/Fig${n}.pdf"
done

echo "== Reference + tables =="
need "reference/SP_2022.json"
need "reference/SP_2023.json"
need "reference/RJ_2022.json"
need "reference/RJ_2023.json"
need "results/publication/tables/N50_SP2022/eval_openai_domain_aggregate.md"
need "results/publication/tables/N50_SP2022/eval_ollama_domain_aggregate.md"

echo "== Generators =="
need "figures/generate_figures.py"
need "figures/generate_figure_1.py"
need "figures/figure_1.tex"
need "figures/data/figure_2_ea_conditions.csv"

echo "== Forbidden / out of scope for this deposit =="
for bad in gold_standards supplementary_hiss benchmarks ESM_1.pdf ESM_2.pdf ESM_3.pdf manuscript.pdf manuscript.tex; do
  if [[ -e "$bad" ]]; then
    echo "UNEXPECTED: $bad (not part of Code Availability package)" >&2
    fail=1
  fi
done

echo "== SHA256SUMS =="
if command -v sha256sum >/dev/null 2>&1; then
  while read -r hash path; do
    [[ -z "${hash:-}" || "$hash" =~ ^# ]] && continue
    path="${path#\*}"
    if [[ ! -f "$path" ]]; then
      echo "SHA miss file: $path" >&2
      fail=1
      continue
    fi
    got=$(sha256sum "$path" | awk '{print $1}')
    if [[ "$got" != "$hash" ]]; then
      echo "SHA mismatch: $path" >&2
      fail=1
    else
      echo "SHA OK: $path"
    fi
  done < SHA256SUMS
elif command -v shasum >/dev/null 2>&1; then
  while read -r hash path; do
    [[ -z "${hash:-}" || "$hash" =~ ^# ]] && continue
    path="${path#\*}"
    got=$(shasum -a 256 "$path" | awk '{print $1}')
    if [[ "$got" != "$hash" ]]; then
      echo "SHA mismatch: $path" >&2
      fail=1
    else
      echo "SHA OK: $path"
    fi
  done < SHA256SUMS
else
  echo "WARN: no sha256sum/shasum; skipped hash check"
fi

if [[ "$fail" -ne 0 ]]; then
  echo "VERIFY FAILED" >&2
  exit 1
fi
echo "VERIFY PASSED"
