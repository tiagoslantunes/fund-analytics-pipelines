<div align="center">

# Fund Analytics Pipelines

**Two configurable workflows for operational fund analytics.**
Consolidate daily reports or analyse monthly client-fund behaviour without hard-coded paths.

[![Quality checks](https://github.com/tiagoslantunes/fund-analytics-pipelines/actions/workflows/quality.yml/badge.svg)](https://github.com/tiagoslantunes/fund-analytics-pipelines/actions/workflows/quality.yml)
[![Python 3.10+](https://img.shields.io/badge/python-3.10+-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![pandas](https://img.shields.io/badge/pandas-data_layer-150458?logo=pandas&logoColor=white)](https://pandas.pydata.org/)
[![Outputs](https://img.shields.io/badge/outputs-Excel_|_CSV-217346?logo=microsoftexcel&logoColor=white)](#outputs)
[![License: MIT](https://img.shields.io/badge/license-MIT-3DA639)](LICENSE)

</div>

The repository exposes both workflows through one command-line interface. Inputs and outputs are configured with CLI flags or environment variables, which makes the pipelines portable across local, scheduled, and reporting environments.

> [!NOTE]
> The code is a generic portfolio example. Validate schemas, controls, and governance
> requirements before using it with operational or confidential data.

## Start here

Start with the [workflow comparison](#workflows), then use `python pipelines.py --help`
to explore the CLI after installing dependencies. [tests/](tests) contains small helper checks;
full reports require your own input files in the schemas below.

## Highlights

- One CLI for two independent workflows: daily WAR reporting and monthly client life cycle.
- Zero hard-coded paths — every input and output is a flag or an environment variable.
- Outlier detection, rankings, correlation analysis, and optional ARIMA forecasts.
- Churn, retention, acquisition, client profiles, and fund transition matrices.
- WAR reports exported to Excel; life-cycle tables exported to Excel and Power BI-friendly CSVs.

## Workflows

| Workflow | Input | Main analysis | Output |
|---|---|---|---|
| WAR report | Daily Excel files | Consolidation, outliers, rankings, correlations, optional ARIMA | Multi-sheet Excel workbook |
| Client life cycle | Monthly CSV snapshot | Movements, churn, retention, profiles, fund transitions | Excel workbook and per-sheet CSVs |

```mermaid
flowchart LR
    A[Source files] --> B[Validate and normalize]
    B --> C{Workflow}
    C -->|WAR| D[Outliers and rankings]
    C -->|Life cycle| E[Churn and transitions]
    D --> F[Excel report]
    E --> G[Excel and CSV outputs]
```

## Project structure

| Path | Purpose |
|---|---|
| [`pipelines.py`](pipelines.py) | CLI, transformations, analytics, and exports |
| [`requirements.txt`](requirements.txt) | Runtime dependencies |
| [`.env.example`](.env.example) | Optional environment-based configuration |
| [`tests/`](tests) | Lightweight helper tests |

## Quick start

```bash
git clone https://github.com/tiagoslantunes/fund-analytics-pipelines.git
cd fund-analytics-pipelines
python -m venv .venv
# macOS/Linux: source .venv/bin/activate
# PowerShell: .\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python pipelines.py --help
```

### WAR report

```bash
python pipelines.py war \
  --input ./data/war_input \
  --output ./out/war \
  --start 2024-01-02 \
  --end 2024-06-30 \
  --glob "*.xlsx"
```

Optional flags can generate per-fund evolution sheets and ARIMA forecasts:

```bash
python pipelines.py war \
  --input ./data/war_input \
  --output ./out/war \
  --evolution-funds "Fund A" "Fund B" \
  --arima-funds "Fund A" \
  --arima-horizon 15
```

### Client life cycle

```bash
python pipelines.py life \
  --csv ./data/life/data.csv \
  --output ./out/life \
  --excel-name Funds_Life.xlsx \
  --first-month-known 2023-11-30
```

### Life-cycle input schema

The CSV must contain `fecha_contenido` (date in `YYYYMMDD` format), `des_produto`
(fund name), `nr_unidades` (units), and `nuc` (numeric client identifier).
Rows with invalid dates, units, or identifiers are dropped, and duplicate
client/fund/date rows are aggregated. Use synthetic identifiers when sharing examples.

## Configuration

Flags take precedence over environment variables.

| Variable | Purpose |
|---|---|
| `WAR_INPUT_DIR` | Folder containing daily WAR workbooks |
| `WAR_OUTPUT_DIR` | WAR report destination |
| `LIFE_INPUT_CSV` | Monthly client-fund CSV |
| `LIFE_OUTPUT_DIR` | Life-cycle output folder |
| `LOG_LEVEL` | Logging level, such as `INFO` or `DEBUG` |

Copy `.env.example` if you want a documented local configuration. The script reads operating-system environment variables; load the file through your shell or scheduler.

## Outputs

The WAR workbook includes the consolidated dataset, fund/day outliers, descriptive statistics, rankings, a full correlation matrix, pairwise summaries, and optional forecast/evolution sheets.

The life-cycle workflow produces monthly KPIs, client/fund counts, combinations, churn, acquisition, retention, client profiles, and transition matrices. Each table is written to the workbook and to a Power BI-friendly CSV.

## Limitations

- Input schemas are assumed, not enforced: column names are validated but types and business
  meaning are not.
- ARIMA forecasts are illustrative; no model selection, diagnostics, or backtesting is run.
- Excel is the delivery format, which caps the practical volume at spreadsheet-sized outputs.
- No incremental state — every run recomputes the full period from the source files.

## Quality checks

Every push runs [`quality.yml`](.github/workflows/quality.yml) on GitHub Actions: dependency
install, a syntax check, a CLI smoke test, and the test suite. To run the same checks locally:

```bash
python -m compileall -q pipelines.py tests
python pipelines.py --help
python -m unittest discover -s tests -v
```

## Author

Tiago Antunes

## License

Released under the [MIT License](LICENSE).
