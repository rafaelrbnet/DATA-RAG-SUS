# Figure generators (HISS / vector)

Generators and CSV inputs. Retained PDFs: `../results/publication/figures/FigN.pdf` (see `../FIGURE_STANDARD.md`).

| Output | Script | Data |
|--------|--------|------|
| `Fig1.pdf` | `generate_figure_1.py` (+ `figure_1.tex` TikZ) | Architecture only |
| `Fig2.pdf` | `generate_figures.py` | `data/figure_2_ea_conditions.csv` |
| `Fig3.pdf` | `generate_figures.py` | `data/figure_3_failure_taxonomy.csv` |
| `Fig4.pdf` | `generate_figures.py` | `data/figure_4_sovereignty.csv` |
| `Fig5.pdf` | `generate_figures.py` | `data/figure_5_refinement.csv` |

## Regenerate

```bash
pip install -r ../requirements-python.txt
python generate_figure_1.py
python generate_figures.py
```
