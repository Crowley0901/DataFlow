# DataFlow | Data Quality Studio

A portfolio project for inspecting, validating, visualizing, and cleaning tabular data without a complex ETL setup. Designed as an accessible, reproducible analyst workflow, inspired by practical data-automation problems.

**[Launch the live DataFlow demo](https://dataflow-8vegbzynsmcexdzukkvqr4.streamlit.app)** · Uses synthetic sample data by default.

## In development: v2 Pipeline Workbench

The separate [v2 alpha](v2/README.md) adds a local declarative ETL engine, typed contracts, quarantine, quality gates, run history, integrity checks, transactional SQLite publication, durable interval schedules, browser-managed scheduling and quality drift review. The original live Streamlit demo below remains available.

## Workflow

1. Select the built-in synthetic sales dataset or upload CSV/XLSX (first sheet).
2. Inspect missing values, exact duplicates, column types and numeric outlier flags.
3. Explore distributions using histograms and box plots.
4. Preview deterministic cleaning operations and export the transformed CSV and audit log.

## Local setup (free)

Requires Python 3.12. From the repository root:

```bash
python -m venv .venv
# Windows PowerShell: .venv\Scripts\Activate.ps1
# macOS/Linux: source .venv/bin/activate
python -m pip install -r requirements.txt
python -m streamlit run app.py
```

The browser opens at http://localhost:8501. Use the sample dataset to try all features without uploading personal data.

## Architecture

```mermaid
flowchart LR
    A[CSV or XLSX] --> B[Validated reader]
    B --> C[Independent analysis engine]
    C --> D[Column profile and IQR flags]
    C --> E[Cleaning pipeline]
    D --> F[Streamlit and Plotly UI]
    E --> F
    E --> G[Clean CSV and audit log]
```

| Layer | Responsibility |
|---|---|
| `app.py` | User interaction, plots, metrics and export |
| `dataflow/engine.py` | Bounded ingestion, deterministic profiling, detection, cleaning |
| `tests/` | Independent engine tests |
| `data/sales_demo.csv` | Synthetic demonstration records with deliberately inserted errors |
| `.github/workflows/ci.yml` | Automated tests on push and pull request |

## Testing

```bash
python -m unittest discover -s tests -v
```

Optional Docker: `docker build -t dataflow .` then `docker run --rm -p 8501:8501 dataflow`.

## Deploy for free

Create a public GitHub repository, push this project, and select `app.py` as the entrypoint on Streamlit Community Cloud. Free hosting resource limits apply. No API keys, paid services, or database are needed.

## Design decisions and limitations

- IQR outliers are transparent statistical flags, **not** ML predictions. They are not automatically removed. Columns with fewer than eight numeric values or zero IQR are skipped.
- The pipeline is intentionally stateless: no database is needed and the original dataset is not overwritten.
- Files are processed in the app server's memory; public hosts are not appropriate for sensitive datasets. File size, row count and column count are bounded; XLSX decompressed size is also limited.
- CSV exports preserve cell values. Treat untrusted data carefully when opening it in spreadsheet programs, which may execute formula-like text.
- Missing numeric values can be replaced with the column median; nonnumeric missing values remain unchanged with that option.
- Planned improvements: explicit column type overrides, additional data rules, configurable anomaly thresholds, and report export.
