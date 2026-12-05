# Artifact evaluation — Code Availability

## Identification

**Article:** Local versus Cloud Large Language Models for Natural-Language-to-SQL Querying of Brazilian Public Health Data: The SUS Data RAG Code-Interpreter Framework  

**Authors:** Rafael Baena Neto; Denise Ribeiro; Vicente Idalberto Becerra Sablón  

**Purpose of this deposit:** Code Availability (frozen validation package + figure generators). Journal Online Resources (`ESM_N.pdf`) are **out of scope**.

**Reference pattern:** https://doi.org/10.5281/zenodo.22776282

## Claims a reviewer can check

1. `scripts/verify_release_artifact.*` passes (layout + `SHA256SUMS`).  
2. Reference JSONs under `reference/` load and support EA evaluation for SP/RJ × 2022/2023.  
3. Aggregates under `results/publication/tables/` are consistent with the reported N=50 tables.  
4. `figures/` regenerates `results/publication/figures/Fig1.pdf`…`Fig5.pdf` (vector; no AI raster for test-data plots).  
5. Evidence software is the same repository (https://github.com/rafaelrbnet/DATA-RAG-SUS) at release `v1.0.0`; this package is its `artifact/` folder.

## Scope boundaries

- No raw DATASUS microdata.  
- No LLM API keys.  
- Timings and EA may vary with hardware/API; schemas, reference sets, and figure regeneration must hold.

## Integrity

```bash
powershell -File scripts/verify_release_artifact.ps1
# or: bash scripts/verify_release_artifact.sh
```
