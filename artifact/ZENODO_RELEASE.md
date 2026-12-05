# Zenodo publication procedure (Code Availability)

Canonical pattern: https://doi.org/10.5281/zenodo.22776282  

Zenodo mints the **version DOI after** the GitHub release / upload. The immutable `v1.0.0` archive must **not** contain a guessed DOI.

## Checklist before tag / upload

- [ ] Package contains only Code Availability materials (no `ESM_*.pdf` SI dump).  
- [ ] Root `CITATION.cff` and `.zenodo.json` share authors (manuscript order) and ORCIDs where available.  
- [ ] Title, version `1.0.0`, MIT, English, open access in `.zenodo.json`.  
- [ ] No `doi` field pre-filled.  
- [ ] Present: `LICENSE`, `README.md`, `CHANGELOG.md`, `ARTIFACT_EVALUATION.md`, `FIGURE_STANDARD.md`, `SHA256SUMS`, `requirements-python.txt`, `.gitignore`, `reference/`, `results/publication/figures/`, `results/publication/tables/`, `scripts/verify_release_artifact.*`.  
- [ ] `scripts/verify_release_artifact.*` passes.  
- [ ] No secrets, raw DATASUS, or unrelated paper content.  
- [ ] `SHA256SUMS` regenerated after freeze.

## Release steps

1. Freeze tree; regenerate `SHA256SUMS`; run verify script.  
2. Tag `v1.0.0` and publish the GitHub release (GitHub→Zenodo integration archives the whole repository, including `artifact/`).  
3. Verify Zenodo record files + metadata.  
4. Record **version DOI** and **concept DOI**.  
5. Put the **version DOI** in the manuscript **Code Availability** statement; update moving `main` badge/`CITATION.cff`.  
6. Do not rewrite the archived tag solely to insert the DOI.

## Suggested release title / text

`SUS Data RAG Code Availability package v1.0.0`

> Immutable Code Availability artifact for the SUS Data RAG paper (HISS): reference evaluation sets, retained publication tables, and vector figure generators/PDFs. See `ARTIFACT_EVALUATION.md` and `SHA256SUMS`.
