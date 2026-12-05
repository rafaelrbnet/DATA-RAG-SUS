#!/usr/bin/env python3
"""Compile figures/figure_1.tex (TikZ) → Fig1.pdf (vector, editorial)."""
from __future__ import annotations

import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
TEX = ROOT / "figure_1.tex"
OUT = ROOT.parent / "results" / "publication" / "figures" / "Fig1.pdf"


def generate(out_path: Path | None = None) -> Path:
    out_path = out_path or OUT
    if not TEX.exists():
        raise FileNotFoundError(TEX)
    work = ROOT / "_build_fig1"
    if work.exists():
        shutil.rmtree(work)
    work.mkdir(parents=True)
    shutil.copy2(TEX, work / "figure_1.tex")
    cmd = ["pdflatex", "-interaction=nonstopmode", "-halt-on-error", "figure_1.tex"]
    proc = subprocess.run(cmd, cwd=work, capture_output=True, text=True)
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout[-2000:] + "\n" + proc.stderr[-1000:])
        raise RuntimeError("pdflatex failed for figure_1.tex")
    built = work / "figure_1.pdf"
    shutil.copy2(built, out_path)
    shutil.rmtree(work, ignore_errors=True)
    return out_path


if __name__ == "__main__":
    path = generate()
    print(f"Wrote {path}")
