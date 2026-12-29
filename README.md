# DataFlow | Data Quality Studio

A portfolio project for inspecting, validating, visualizing, and cleaning tabular data without a complex ETL setup. Designed as an accessible analyst workflow, inspired by practical data-automation problems. Designed for reproducible data workflows.

**[Launch the live DataFlow demo](https://dataflow-8vegbzynsmcexdzukkvqr4.streamlit.app)** · Uses synthetic sample data by default.

## Latest engineering milestone — v2

**[DataFlow 2.0 — Pipeline Workbench](https://github.com/Crowley0901/DataFlow/tree/v2/pipeline-workbench/v2)** · Alpha 9, separate local development application.

Declarative ETL, typed data contracts, quality gates, quarantine, verified artifacts, transactional SQLite publication, a visual editor and managed interval schedules with retries and history.

New in Alpha 9: a verified operational dashboard reconciles sales, returns, expenses, receipts and SLA performance against the original published records, with separate time scopes and exact lineage. The engine retains exact producer schemas, durable schedules and transactional append/keyed merge publication.

**Verification:** 116 passing checks (82 engine, 23 workbench/API, 7 Chromium, 4 producer-backed integration). [View successful CI run](https://github.com/Crowley0901/DataFlow/actions/runs/52568644422).

[Verified operational analytics](https://github.com/Crowley0901/DataFlow/tree/v2/pipeline-workbench/v2#verified-operational-analytics-alpha-9) · [Dashboard capture](https://github.com/Crowley0901/DataFlow/blob/f0d5accd3bd5ea466e182740c364ce91d399729b/v2/docs/screenshots/operational-analytics.png) · [Operational data interoperability](https://github.com/Crowley0901/DataFlow/tree/v2/pipeline-workbench/v2#operational-data-interoperability-alpha-8) · [Architecture, setup and limitations](https://github.com/Crowley0901/DataFlow/tree/v2/pipeline-workbench/v2#architecture) · [Source code](https://github.com/Crowley0901/DataFlow/tree/v2/pipeline-workbench/v2) · [Browser captures](https://github.com/Crowley0901/DataFlow/tree/v2/pipeline-workbench/v2/docs/screenshots) · [Verified publication capture](https://github.com/Crowley0901/DataFlow/blob/130a79479ec6a558b0b8caac92e3b3ebb19ab9bf/v2/docs/screenshots/publication.png) · [Development pull request](https://github.com/Crowley0901/DataFlow/pull/1)

![DataFlow 2.0 — Pipeline Workbench verified browser capture using fictional records](https://raw.githubusercontent.com/Crowley0901/DataFlow/v2/pipeline-workbench/v2/docs/screenshots/workbench.png)

The live demonstration above is v1. The newer alpha remains local-only and has not been deployed as a production service.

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
