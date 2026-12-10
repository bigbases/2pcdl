# 2PCDL Experimental Results & Reproducibility Scripts

This directory contains all raw per-run logs (`raw/*.jsonl`), aggregated and per-run CSV summaries (`summary/*.csv`), testbed environment profiles (`env-es.md`, `env-ch.md`), benchmark execution scripts, and the deterministic analysis and claim-verification scripts that produce every table, plot series, and empirical macro in the paper.

## Regenerating All CSV Summaries, Tables, Plot Series, and Claim Checks

From `results/` (on Windows, set `PYTHONUTF8=1` first):

```bash
python3 analyze.py
python3 derive_main.py
python3 ledger.py
```

- `analyze.py` reads `raw/*.jsonl` and writes `summary/*.csv` plus `generated/tab-*.tex` and `generated/plot-*.csv`.
- `derive_main.py` derives `generated/plot-scale-*.csv` (Figure 8) and `generated/plot-extpg-*.csv` (Figure 9) from `generated/tab-scale.tex` and `generated/tab-extpg.tex`.
- `ledger.py` verifies all **81 quantitative claims** (`claims.md`, `claims: 81/81 pass`) and writes `generated/numbers.tex` and `number_ledger.md` (`1,243` macro entries).

See the root [`README.md`](../README.md) for full cluster setup instructions and the complete Table-by-Table and Figure-by-Figure reproduction commands.
