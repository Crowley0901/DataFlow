# DataFlow v2 | Pipeline Workbench

**Alpha 9 — reconciled operational analytics, cross-project CSV contracts, verified business-key publication and managed interval schedules.** A portfolio project extending the original Streamlit data explorer into a reusable, testable data-processing engine. The original live demo remains on the repository's main branch.

## Verified browser screenshots (alpha 4)

![Pipeline workbench with a passing sample quality gate](docs/screenshots/workbench.png)

[Quality comparison](docs/screenshots/comparison.png) · [Mobile workbench](docs/screenshots/mobile.png) · captured during the successful Chromium workflows with fictional inputs.

### Why

An analyst often needs to clean the same kind of file every week. Manual spreadsheet operations are hard to reproduce, and an invalid record can quietly contaminate a downstream report. DataFlow expresses those steps as a versioned JSON data contract, records rejected data and why it failed, and provides a quality gate that can block downstream publication.

## Architecture

```mermaid
flowchart LR
    A[CSV / XLSX / SQLite] --> B[Bounded source adapter]
    C[JSON data contract] --> D[Deterministic transformations]
    B --> D
    D --> E[Contract validation]
    E --> F[Clean records]
    E --> G[Quarantine and warnings]
    D --> H[Dropped duplicates]
    F --> I[Quality gate and artifact store]
    G --> I
    H --> I
    I --> J[SQLite run history]
    I --> K[Offline HTML + manifest]
    J --> L[Compare / verify]
    K --> L
```

| Module | Responsibility |
|---|---|
| `flow/config.py` | Pydantic models, typed rules and versioned configuration |
| `flow/source.py` | CSV/XLSX/SQLite adapters, source lineage and input limits |
| `flow/engine.py` | Ordered transforms, deterministic validation, quarantine and gate |
| `flow/store.py` | Atomic artifact publication, local history, checksums and comparisons |
| `flow/__main__.py` | CLI commands and exit codes |
| `flow/destination.py` | Verified, quality-gated publication to dedicated SQLite destinations |
| `flow/analytics.py` | Read-only provenance validation and reconciled operations/SLA indicators from published snapshots |
| `flow/schedule.py` | Durable interval schedules, atomic claims, bounded retries and attempt history |

No paid API, cloud account or network connection is required after installation.

## Run locally

Python 3.12. From the repository root on the v2 branch:

```sh
cd v2
python -m venv .venv
# macOS/Linux: source .venv/bin/activate
# Windows PowerShell: .venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m flow validate --pipeline examples/sales_pipeline.json
python -m flow run --pipeline examples/sales_pipeline.json --source examples/sales_dirty.csv
python -m flow history
python -m flow verify RUN_ID
python -m flow compare BEFORE_RUN_ID AFTER_RUN_ID
python -m unittest discover -s tests -v
```

Replace the run ID placeholders with IDs from history. The optional global `--workspace PATH` flag goes before the subcommand (default: `workspace`). Open the printed `report_html` path in a browser. The [example HTML report](examples/example_report.html) is generated from the supplied synthetic dataset; download and open it locally.

### Demonstration output

The bundled sales contract has 13 source records. An exact duplicate is removed. A negative amount and an invalid calendar date are quarantined. Two unknown regions raise warnings without rejection. The permissive sample gate passes.

| Metric | Expected |
|---|---:|
| Input | 13 |
| Clean | 10 |
| Quarantined | 2 |
| Duplicate records removed | 1 |
| Warning records | 2 |

Invariant: **input = clean + quarantine + dropped**. Source-record IDs are one-based data-record ordinals, not file-line numbers. Exact duplicate removal keeps the first occurrence; key uniqueness instead flags every conflicting nonblank key in the post-transform dataset.

## Operational data interoperability (alpha 8)

Two versioned example contracts consume the actual authenticated CSV formats exported by the other repositories in this portfolio.

| Producer | Contract | Example | Publication strategy |
|---|---|---|---|
| [Enterprise Manager](https://github.com/Crowley0901/EnterpriseManager/tree/v2/operations-platform/v2) | [Operations report](examples/enterprise_operations_pipeline.json) | [15 report records](examples/enterprise_operations.csv) | Append verified report snapshots |
| [SmartDesk](https://github.com/Crowley0901/SmartDesk/tree/v2/service-operations/v2) | [SLA snapshot](examples/smartdesk_sla_pipeline.json) | [2 incident records](examples/smartdesk_sla.csv) | Merge by incident ID, for a single installation |

Select an **Example contract** in the workbench and click **Load example**. Both contracts enforce the exact ordered source header before transformation, refuse renamed/missing/extra columns, validate types and permitted enums, preserve values without transformations, and require zero rejected rows for publication. Enterprise Manager preserves signed integer cents (including negative daily net revenue) and nullable report dimensions. SmartDesk validates timezone-aware timestamps, incident keys, priority/status enums and nonnegative SLA durations. Blank lifecycle timestamps remain valid. These are structural and row-level contracts, not a substitute for reconciliation or authorization in the producing application.

```sh
python -m flow run --pipeline examples/enterprise_operations_pipeline.json --source examples/enterprise_operations.csv
python -m flow run --pipeline examples/smartdesk_sla_pipeline.json --source examples/smartdesk_sla.csv
python -m flow publish ENTERPRISE_RUN_ID --destination operations.sqlite3 --target operations
python -m flow publish SMARTDESK_RUN_ID --destination operations.sqlite3 --target incidents --mode merge --key id
```

Replace the run IDs with the values printed by the run commands. For real data, download only reports the authenticated operator is allowed to access; copy them into a trusted local input directory. These adapters do not connect to production services or bypass their permissions. Use one incident table per source installation; publish snapshots in chronological order and from a consistent authorized scope. Merge does not remove absent tickets or infer freshness from timestamps. In Enterprise Manager reports the period, payment-method and daily rows describe the same business activity at different grains: do not sum them together or combine overlapping periods indiscriminately.

### Reproducible integration tests

The dedicated CI job checks out exact producer commits and invokes their real authenticated API endpoints against isolated databases with fictional data. It verifies the exported records against the bundled examples, reconciles sales/returns with the Enterprise Manager JSON report, tests a negative return-only day, and matches SLA breaches and current ticket counts against SmartDesk's metrics API. Both streams publish into separate managed tables in one SQLite database; retries and replay are tested.

- Enterprise Manager: [pinned producer](https://github.com/Crowley0901/EnterpriseManager/tree/62959707c659d8fd0b90bf80b52dbba23cfeb367/v2)
- SmartDesk: [pinned producer](https://github.com/Crowley0901/SmartDesk/tree/5efacd6571cbc18dfd688b43dc649cedefb37835/v2)

To run locally, clone those versions beside the DataFlow repository, then from DataFlow's v2 directory (POSIX shell):

```sh
export DF_ENTERPRISE_ROOT=../../EnterpriseManager/v2
export DF_SMARTDESK_ROOT=../../SmartDesk/v2
python -m pip install -r requirements-ui.txt -r "$DF_ENTERPRISE_ROOT/requirements.txt" -r "$DF_SMARTDESK_ROOT/requirements.txt"
python -m unittest discover -s integration_tests -v
```

The example files can be regenerated with `python integration_tests/exports.py` using those same pinned sources. The producer-backed tests are separate from the normal local engine suite so stand-alone DataFlow users do not need the other repositories. [Reverification against the current Alpha 8 / Alpha 9 producers](https://github.com/Crowley0901/DataFlow/actions/runs/52603609233) passed all 116 checks, including the four producer-backed integration cases.

## Verified operational analytics (alpha 9)

![Verified operational dashboard, captured in Chromium with fictional records](docs/screenshots/operational-analytics.png)

The browser workbench now includes **Operational analytics**, with independent financial and incident/SLA cards. Select a compatible managed publication and click **Review operations** or **Review incidents**. To try it with the fictional examples, load the two cross-project contracts, run each pipeline, and publish to separate targets in the local managed destination.

The operations card reports gross sales, returns, net sales, expenses, purchase receipts and transaction counts, plus daily and payment-method breakdowns. It selects one branch and one reporting-period publication, not all historical rows in the target. The three report grains reconcile but are not added together. Amounts are exact signed integer cents in the JSON output and formatted as decimal currency units by the UI; the source exports do not specify a currency. Net sales are not profit.

The incident card reports incident counts by status and team, active critical incidents, and response/resolution breaches. It recomputes the SLA state and overdue duration from each record's deadline, completion time and export clock. The indicators describe the exported authorized/filtered scope, not necessarily the organization's full queue.

### Integrity and snapshots

- The destination is opened read-only, using one SQLite read transaction. No reporting query creates tables or publishes records. The original run workspace is required; all artifact checksums are verified and the selected publication metadata and rows are compared against its clean CSV, with exact source-record lineage.
- Analytics requires a passing, nonempty source snapshot of no more than 5,000 records without quarantined or dropped rows. Extra, missing, changed or mixed-lineage destination rows block the result instead of yielding partial indicators. This validates local consistency, not cryptographic proof that a source was downloaded from a particular production installation.
- Operations reports require append mode and compatible ordered columns. Incident snapshots may use append mode for history, or merge mode with exactly the `id` key. Append mode reviews one explicit run (latest by default); the browser lists up to 20 recent publications per compatible target. Merge mode permits only the latest committed publication and only if the entire target equals that source snapshot. If a narrower export leaves older IDs behind, use an independent append target or republish a complete consistent-scope snapshot. Merge does not delete absent records.
- Financial reconciliation rejects duplicate period/daily/payment metrics, wrong dimensions, missing totals, inconsistent signed net sales or conflicting transaction counts. SLA reconciliation rejects mixed clocks, duplicate IDs and mismatched state/duration values. Source and destination row-level verification does not bypass producer permissions.
- The cards show distinct reporting intervals and scope. There is no automatic connection to production, no cross-organization aggregation and no assumption that an export contains all business activity.

From the repository's `v2` directory after the publication commands above:

```sh
# List compatible targets and available recent publications.
python -m flow analytics --destination operations.sqlite3
# Verify and report the latest operations publication.
python -m flow analytics --destination operations.sqlite3 --target operations
# Select a specific append snapshot (replace RUN_ID with an actual published ID).
python -m flow analytics --destination operations.sqlite3 --target operations --run-id RUN_ID
python -m flow analytics --destination operations.sqlite3 --target incidents
```

Use the original `--workspace PATH` before the subcommand if the publication was created in a different workspace. Browser analytics is limited to the workbench's dedicated managed destination; CLI analytics may read a different dedicated destination with its original history and artifacts.

## Visual contract editor (alpha 5)

![Visual contract rule and quality gate editor](docs/screenshots/visual-editor.png)

[Mobile visual editor](docs/screenshots/mobile-editor.png) · actual Chromium captures.

Select **Visual editor** from the browser workbench. The existing JSON is parsed and normalized by the same typed contract schema used for execution. An isolated draft supports:

- Source kind, optional exact ordered source schema, and sheet/table selection; pipeline name and quality gate.
- Add, remove and reorder every supported transform: trim, case conversion, rename mappings, fill and deduplication.
- Add, remove and reorder every supported rule: required, data type, numeric range, allowed values and uniqueness; rule ID and severity.
- Structured lists and mappings, including literal values containing whitespace. Decimal bounds and rejected fractions remain strings, avoiding browser floating-point conversion.
- Validate and apply the draft to JSON, or cancel without modifying the current contract. A draft alone does not create a run; explicitly run the pipeline after applying. Invalid contracts remain in the JSON editor for correction before opening the visual editor.

The normalization endpoint is subject to the same local-origin, size and schema validation constraints as execution. It never reads source data, creates a run or publishes a result. The editor supports the complete version 1 contract model; new schema versions require corresponding editor updates. The JSON workbench and CLI remain available.

## Local browser workbench (alpha 4)

```sh
python -m pip install -r requirements-ui.txt
python -m flow.web
```

Open http://127.0.0.1:8765. The workspace opens with the bundled fictional sales CSV and contract. Additional cross-project example contracts are selectable. Edit the JSON, validate its schema, select a matching file and run the pipeline. The result displays gate status, record disposition, per-rule failure counts and transformation trace. Run history supports verified artifact review and side-by-side metric deltas between two runs of the same pipeline (including a warning when the contract changes). The schedule panel shows operational status without exposing full paths. Browser-managed schedules store an immutable copy of the current validated contract and a source filename restricted to the configured input root. Create, pause, resume, execute up to five due tasks, and review attempt history in the workbench. CLI schedules remain read-only in the browser; the external CLI worker can execute both types. No automatic background worker is installed. Verified destination publication is available in the browser; abandoned-claim recovery remains CLI-only. A schedule name cannot be reused or edited; create a new name for a changed contract.

Set `DF_INPUT_ROOT` to a dedicated directory containing trusted local data files, and `DF_WORKSPACE` to the desired history/artifact directory. Only regular CSV, XLSX and SQLite files directly inside the input directory are selectable; symlinks, traversal and mismatched file types are refused. No arbitrary upload or file-view endpoint is offered. Keep your data and workspace private.

The launcher binds to loopback only, checks host/origin and requires a custom header for mutations. It is not authenticated or intended for a shared/public network. Do not expose the server externally or grant other users access to the local workspace. Concurrent local filesystem modification is outside this trusted-input model.

## Configure a data contract

```json
{
  "version": 1,
  "name": "inventory",
  "source": {"kind": "csv"},
  "transforms": [{"op": "trim", "columns": ["sku", "quantity"]}],
  "rules": [
    {"id": "sku-required", "kind": "required", "columns": ["sku"]},
    {"id": "sku-unique", "kind": "unique", "columns": ["sku"]},
    {"id": "quantity-int", "kind": "type", "column": "quantity", "data_type": "integer"},
    {"id": "quantity-range", "kind": "range", "column": "quantity", "minimum": "0"}
  ],
  "gate": {"max_rejected_fraction": "0", "min_clean_rows": 1}
}
```

| Transform | Behavior |
|---|---|
| trim | Remove surrounding whitespace |
| case | Lowercase or uppercase |
| rename | Rename columns; collision fails |
| fill | Replace blank values with configured text |
| deduplicate | Keep first row for exact selected-column tuple |

| Validation | Behavior |
|---|---|
| required | Reject blank selected fields |
| type | Integer, finite decimal or strict ISO calendar date |
| range | Decimal inclusive minimum/maximum |
| allowed | Exact membership in a configured list |
| unique | Reject all duplicate nonblank composite keys |

Rules default to error; set `"severity":"warning"` to record without rejecting. Except required, rules skip blank values, so combine required with type/range when blanks are not permitted. No executable expressions or arbitrary SQL. All transformations operate on text values; validation does not coerce them into database types. A gate uses rejected / evaluated records after duplicate removal, with zero evaluated records treated as zero rejected fraction; minimum clean row count independently applies.

### Sources

- CSV: UTF-8, optional BOM, strict record shape.
- XLSX: first sheet or explicit `{"kind":"xlsx","sheet":"Sales"}`. Formula cells are rejected rather than evaluated. Export values-only workbooks.
- SQLite: `{"kind":"sqlite","table":"sales"}`. Ordinary table with declared non-null primary key, read-only transaction, ordered by its key. No views, virtual tables or SQL expressions. Input fingerprint hashes logical ordered records and headers, not the original file bytes.

Limits: 10 MiB CSV/XLSX, 50 MiB XLSX uncompressed, 100 MiB SQLite including WAL, 50,000 data records, 100 columns, one million cells, 16,384 characters per cell, 20 MiB decoded cell text. No guarantee against every malicious file: this alpha is intended for trusted local inputs, not public file uploads.

### Run artifacts

All files are written under `workspace/runs/RUN_ID/`.

| File | Purpose |
|---|---|
| clean.csv | Valid records and source lineage |
| quarantine.csv | Invalid records, failing rule IDs and lineage |
| dropped.jsonl | Duplicate records and transform step |
| warnings.jsonl | Source record and advisory rule IDs |
| report.json / report.html | Summary and offline human-readable report |
| pipeline.json | Validated configuration snapshot |
| manifest.json | SHA-256 hashes of artifacts, configuration and logical source |

History is indexed in local SQLite. The verify command checks manifest and artifact hashes against the catalog. This detects accidental corruption; it is not a signed or tamper-proof audit log. A process crash between directory publication and history insertion may leave an orphan folder. Compare checks both runs first and flags configuration changes; a changed ruleset makes quality deltas less directly comparable.

**Privacy:** runs are local and contain raw data. Do not commit your workspace or upload private datasets to the portfolio. Raw CSV is for machine consumption: spreadsheet applications can interpret formula-like values. Use the escaped HTML summary for safe review; sanitize untrusted data before importing into spreadsheets. The engine does not upload or automatically publish files; publication is an explicit local action. A failed gate still writes review artifacts.

### Transactional destination (alpha 7)

![Verified business-key publication history](docs/screenshots/publication.png)

Capture from [passing Chromium workflows](https://github.com/Crowley0901/DataFlow/actions/runs/52423915113) using fictional records.

After a passing run, explicitly publish the clean artifact to a dedicated local database. Choose append for snapshot history or merge for keyed current-state tables.

```sh
python -m flow publish RUN_ID --destination destination.sqlite3 --target sales_snapshots
python -m flow publish RUN_ID --destination destination.sqlite3 --target sales_current --mode merge --key order_id
python -m flow publication-history --destination destination.sqlite3 --target sales_current
```

- The command verifies artifacts against the run catalog and refuses a failed gate.
- Creates managed table `df_sales`; all data columns are text, with source-record and run-ID lineage. A schema change requires a new target.
- The rows and publication catalog are committed in a single SQLite transaction; failure rolls back both.
- The same logical source and configuration, targeting the same table with the same clean artifact checksum, replay the original publication instead of appending duplicates. A different output for the same fingerprint is refused.
- Append mode records a new snapshot for each new source/config fingerprint. Merge mode requires 1–8 exact output column names as ordered business keys. Blank or duplicate keys reject the entire transaction. Existing keys update their values and latest lineage; new keys insert rows. Missing keys are not deleted. Key values are exact case-sensitive text; equal values with different formatting are different keys.
- Mode, ordered key columns and schema are immutable per target. Publication history records inserted/updated counts and the original run; replay never rewinds a newer publication. The most recently committed different source/config wins, not a timestamp extracted from the data.
- Existing v1 destination catalogs upgrade in a single transaction, preserving append targets and history (legacy timestamps remain unknown). Older clients refuse upgraded catalogs.
- Existing unrelated databases are refused; use a dedicated destination outside the run artifact directory and history database. A failed first CLI initialization can leave an empty file; inspect it and choose a new filename. This alpha is local/trusted-input only; checksums are not signatures, and simultaneous modification of local artifact files is unsupported.

**Browser workflow:** select a passing stored run, use the verified output schema to select business keys, enter a target name and explicitly publish. The managed destination is `DF_WORKSPACE/managed-publications.sqlite3` (no arbitrary path input; symlinks and hard links refused). The first 100 targets are listed, with paginated publication history, current record counts and inserted/updated counts. A failed first managed initialization can be retried if the destination is an empty file. Use the CLI for independent destinations or targets beyond the browser list. The workbench is loopback-only and intended for trusted local users.

[Alpha 1 CI](https://github.com/Crowley0901/DataFlow/actions/runs/51396573963) verified 28 tests and the sample pipeline. [Alpha 2 CI](https://github.com/Crowley0901/DataFlow/actions/runs/51399184461) passed 37 tests plus sample publication and replay checks.

### Scheduled runs and drift (alpha 3)

Register a named schedule with an explicit time zone and absolute source paths (relative inputs are resolved when registered). The command validates the contract when registering; the input file can arrive later.

```sh
python -m flow schedule-add daily-sales --pipeline examples/sales_pipeline.json --source examples/sales_dirty.csv --every-minutes 1440 --first-due 2026-12-24T08:00:00-06:00 --max-attempts 3 --retry-minutes 5
python -m flow schedule-list
python -m flow run-due
python -m flow schedule-history daily-sales
python -m flow schedule-drift daily-sales OCCURRENCE_UTC
python -m flow schedule-pause daily-sales
python -m flow schedule-resume daily-sales
```

Replace `OCCURRENCE_UTC` with the `due` value shown in schedule history. The executable is a **one-shot local worker**: call `run-due` manually or configure your own operating system task scheduler to invoke it periodically. No background service, cloud scheduler or automatic destination publication is installed.

- Schedules use fixed UTC intervals (not local-calendar recurrence or daylight-saving rules). When polling late, the newest due occurrence is claimed and older missed occurrences are counted as coalesced. A schedule has at most one active claim, even when multiple workers poll the same SQLite workspace.
- Input or configuration errors before artifact publication are retried after the configured delay, up to five attempts. A failed quality gate records its artifacts and is not retried. A paused schedule does not claim additional work; an in-flight attempt can finish.
- The run catalog and successful attempt completion commit in the same database transaction. A storage failure or interrupted process may leave a running claim; it is never silently re-executed. After verifying the worker is stopped, explicitly mark that occurrence abandoned with `python -m flow schedule-abandon daily-sales OCCURRENCE_UTC --worker-stopped --reason "worker stopped"`. A stale worker cannot commit its run after abandonment.
- Attempts are recorded with timestamps, retry state and a bounded error class, not raw data. `schedule-drift` verifies both run manifests and compares the selected run against the preceding passing run of the same schedule; configuration and source changes are flagged. A first occurrence has no baseline.
- Scheduling observes the current configuration and source file contents at execution time, not immutable copies at registration. Snapshotting files during external writes and distributed execution are outside this local alpha.

### CLI exit codes

| Exit | Meaning |
|---|---|
| 0 | Success / gate passed |
| 1 | File, storage or execution error; due attempt failed or is waiting to retry |
| 2 | Invalid pipeline or command arguments |
| 3 | Pipeline completed but quality gate failed |

## Verification and roadmap

[Alpha.9 GitHub Actions](https://github.com/Crowley0901/DataFlow/actions/runs/52568644422) passed **116 distinct checks**: 82 engine, 23 workbench/API, seven Chromium workflows and four producer-backed integration tests. The operational panel reconciles exact published values, source metrics and lineage; the Chromium suite also verifies its responsive layout.

[Alpha.8 GitHub Actions](https://github.com/Crowley0901/DataFlow/actions/runs/52559490000) passed **99 distinct checks**: 69 engine, 21 workbench/API, six Chromium workflows and three producer-backed integration tests. The interoperability job exercises real authenticated exports from the pinned repositories, exact source schemas, financial and SLA reconciliation, and separate managed publication targets.

[Alpha.7 GitHub Actions](https://github.com/Crowley0901/DataFlow/actions/runs/52423472502) verified 62 engine tests, 20 workbench API/security tests and five Chromium workflows (87 distinct checks). New coverage includes keyed inserts/updates, composite keys, immutability of target policies, duplicate/blank key rollback, legacy destination migration, replay after newer publications, destination isolation and browser publication history.

[Alpha.4 GitHub Actions](https://github.com/Crowley0901/DataFlow/actions/runs/52397718766) passed all 51 engine tests (including the deduplication trace regression), covering parsing, transformations, contracts, gates, publication, scheduling, concurrent claims, replay, retries, transactional recovery and CLI behavior. The workflow also validates the sample artifacts and CLI smoke checks.

The same CI run passed nine workbench API/security integration tests and two Chromium workflows for execution, verified history, quality comparison and mobile layout. The latest captures include the corrected count of removed records and readable quality percentages.

[Alpha.6 GitHub Actions](https://github.com/Crowley0901/DataFlow/actions/runs/52411545345) verified 51 engine tests, 15 workbench API/security tests and four Chromium workflows (70 distinct checks), including schedule creation, pause/resume, due execution, attempt history, source isolation and symlink rejection.

[Alpha.5 GitHub Actions](https://github.com/Crowley0901/DataFlow/actions/runs/52401416796) passed 51 engine tests, 11 workbench API/security tests and three Chromium workflows. The editor tests exercise draft cancellation, ordering, rule creation, invalid gate rejection, corrected validation feedback, decimal preservation, execution and mobile layout.

Next milestones: schedule editing/versioning, richer audit export and configurable retained history. This alpha is a local single-process pipeline, not a distributed ETL platform or production service.
