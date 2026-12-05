# SUS Data RAG — Code Availability package

Frozen **Code Availability** artifact for:

*Local versus Cloud Large Language Models for Natural-Language-to-SQL Querying of Brazilian Public Health Data: The SUS Data RAG Code-Interpreter Framework*

**(Health Information Science and Systems).**

**Software repository:** https://github.com/rafaelrbnet/DATA-RAG-SUS (this folder is `artifact/` in that repository)  
**Archived version:** release `v1.0.0` (Zenodo)

This folder archives the materials needed to cite and reproduce the **code / validation side** of the paper (reference evaluation sets, retained publication tables, and figure generators). It is **not** the journal Supplementary Information (Online Resources / `ESM_N.pdf` are submitted with the manuscript).

Pattern follows Denise’s Zenodo software deposit standard (reference: https://doi.org/10.5281/zenodo.22776282). Release procedure: [`ZENODO_RELEASE.md`](ZENODO_RELEASE.md). Reviewer checklist: [`ARTIFACT_EVALUATION.md`](ARTIFACT_EVALUATION.md). Figure rules: [`FIGURE_STANDARD.md`](FIGURE_STANDARD.md).

## Package layout

```text
README.md, LICENSE, .gitignore   # CITATION.cff and .zenodo.json live at the repository root
ZENODO_RELEASE.md, ARTIFACT_EVALUATION.md, CHANGELOG.md, SHA256SUMS
FIGURE_STANDARD.md, REPRODUCE.md, requirements-python.txt
reference/                         # SP|RJ × 2022|2023 reference evaluation JSON
results/publication/figures/       # Fig1.pdf … Fig5.pdf (vector)
results/publication/tables/        # retained EA aggregates for table checks
figures/                           # generators + CSVs (TikZ / matplotlib)
scripts/verify_release_artifact.*  # layout + SHA256 checks
```

## What is excluded

- Raw DATASUS DBC/Parquet dumps  
- API keys / `.env`  
- HISS Online Resources (`ESM_*.pdf`) — journal SI, not this deposit  
- Unrelated papers / contaminated runs  

## Quick start

1. Verify layout and integrity:

```bash
# Windows
powershell -File scripts/verify_release_artifact.ps1
# Unix
bash scripts/verify_release_artifact.sh
```

2. Follow [`REPRODUCE.md`](REPRODUCE.md) with the repository at release `v1.0.0`.  
3. Regenerate figures:

```bash
pip install -r requirements-python.txt
python figures/generate_figure_1.py   # needs pdflatex
python figures/generate_figures.py
```

Outputs: `results/publication/figures/FigN.pdf`.

## Citation

See `../CITATION.cff`. After Zenodo mints the **version DOI**, cite that DOI in the manuscript Code Availability statement and update the moving `main` branch — do not rewrite the archived tag.

## License

MIT (same as the repository root `LICENSE`).
