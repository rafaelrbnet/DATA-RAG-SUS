# Publication figure standard (HISS / Springer Nature)

Applies to retained vector figures under `results/publication/figures/`.

## Naming

| Role | Pattern | Example |
|------|---------|---------|
| Manuscript figure | `FigN.pdf` | `Fig1.pdf` … `Fig5.pdf` |
| Generators | `figures/generate_figure_1.py`, `figures/generate_figures.py`, `figures/figure_1.tex` | TikZ + matplotlib |

Do **not** use `Figure_N`, `fig_1`, or ad-hoc prefixes for retained manuscript figures.

## Vector requirement

- Deposit **PDF** (vector). Prefer TikZ/LaTeX or matplotlib with PDF backend.
- Do not deposit raster-only figures (PNG/JPEG) as the manuscript figures of record.
- Fonts embedded; text remains selectable where the toolchain allows.

## Style (editorial)

- Dark ink on white; restrained greys for secondary series.
- Axis titles and tick labels readable at single-column width (~85 mm) and full text width.
- Avoid chartjunk: no 3D effects, heavy shadows, or decorative gradients.

## Regeneration

```bash
pip install -r requirements-python.txt
python figures/generate_figure_1.py   # needs pdflatex
python figures/generate_figures.py
```

Outputs land in `results/publication/figures/`.

## Venue note

This deposit supports a Springer Nature journal manuscript (HISS / sn-jnl). Caption text lives in the manuscript, not inside the PDF files.
