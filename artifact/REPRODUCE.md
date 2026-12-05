# Reproduction — Code Availability package

Full software execution uses the repository at release `v1.0.0` (code at the root, this package under `artifact/`) **plus** public DATASUS inputs (not shipped here).

## Pin

```text
https://github.com/rafaelrbnet/DATA-RAG-SUS
tag v1.0.0
```

```bash
git clone https://github.com/rafaelrbnet/DATA-RAG-SUS.git
cd DATA-RAG-SUS
git checkout v1.0.0
```

## Environment

Follow the repository `README.md` / `pyproject.toml`. Configure Ollama and/or OpenAI via `.env.example` — never commit secrets. Figure/plot deps for this deposit: `requirements-python.txt`.

## Reference evaluation sets

Place these files where the evidence-repo evaluators expect them:

```text
reference/SP_2022.json
reference/SP_2023.json
reference/RJ_2022.json
reference/RJ_2023.json
```

## Check retained aggregates

Compare your runs to `results/publication/tables/N50_SP2022/` and the paper tables.

## Regenerate publication figures

```bash
pip install -r requirements-python.txt
python figures/generate_figure_1.py    # TikZ → Fig1.pdf
python figures/generate_figures.py     # Fig2 … Fig5
```

Vector outputs land in `results/publication/figures/` (see `FIGURE_STANDARD.md`).

## Verify deposit

```bash
powershell -File scripts/verify_release_artifact.ps1
# or: bash scripts/verify_release_artifact.sh
```
