# Verify Zenodo Code Availability deposit layout (RCS pattern adapted).
$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)
Set-Location $Root

$fail = 0
function Need([string]$path) {
  if (-not (Test-Path -LiteralPath $path)) {
    Write-Host "MISSING: $path" -ForegroundColor Red
    $script:fail = 1
  } else {
    Write-Host "OK: $path"
  }
}

Write-Host "== Root metadata =="
@(
  "../.zenodo.json", "../CITATION.cff", "LICENSE", "README.md", "CHANGELOG.md",
  "ZENODO_RELEASE.md", "ARTIFACT_EVALUATION.md", "FIGURE_STANDARD.md",
  "REPRODUCE.md", "SHA256SUMS", "requirements-python.txt", ".gitignore"
) | ForEach-Object { Need $_ }

Write-Host "== Publication figures =="
1..5 | ForEach-Object { Need "results/publication/figures/Fig$_.pdf" }

Write-Host "== Reference + tables =="
@(
  "reference/SP_2022.json", "reference/SP_2023.json",
  "reference/RJ_2022.json", "reference/RJ_2023.json",
  "results/publication/tables/N50_SP2022/eval_openai_domain_aggregate.md",
  "results/publication/tables/N50_SP2022/eval_ollama_domain_aggregate.md"
) | ForEach-Object { Need $_ }

Write-Host "== Generators =="
@(
  "figures/generate_figures.py", "figures/generate_figure_1.py",
  "figures/figure_1.tex", "figures/data/figure_2_ea_conditions.csv"
) | ForEach-Object { Need $_ }

Write-Host "== Forbidden / out of scope =="
@("gold_standards", "supplementary_hiss", "benchmarks", "ESM_1.pdf", "ESM_2.pdf", "ESM_3.pdf", "manuscript.pdf", "manuscript.tex") | ForEach-Object {
  if (Test-Path -LiteralPath $_) {
    Write-Host "UNEXPECTED: $_" -ForegroundColor Red
    $script:fail = 1
  }
}

Write-Host "== SHA256SUMS =="
Get-Content SHA256SUMS | ForEach-Object {
  $line = $_.Trim()
  if (-not $line -or $line.StartsWith("#")) { return }
  $parts = $line -split "\s+", 2
  if ($parts.Count -lt 2) { return }
  $expect = $parts[0]
  $path = $parts[1].TrimStart("*")
  if (-not (Test-Path -LiteralPath $path)) {
    Write-Host "SHA miss file: $path" -ForegroundColor Red
    $script:fail = 1
    return
  }
  $got = (Get-FileHash -Algorithm SHA256 -LiteralPath $path).Hash.ToLowerInvariant()
  if ($got -ne $expect.ToLowerInvariant()) {
    Write-Host "SHA mismatch: $path" -ForegroundColor Red
    $script:fail = 1
  } else {
    Write-Host "SHA OK: $path"
  }
}

if ($fail -ne 0) {
  Write-Host "VERIFY FAILED" -ForegroundColor Red
  exit 1
}
Write-Host "VERIFY PASSED" -ForegroundColor Green
