# Fund analytics pipelines

Two pandas workflows behind one command-line script, [`pipelines.py`](pipelines.py):

- `war` consolidates daily fund Excel reports over a date range into one workbook with outliers, descriptive statistics, rankings and correlations between funds, plus optional per-fund evolution sheets and short ARIMA forecasts.
- `life` takes monthly snapshots of client holdings per fund and produces client life-cycle tables: monthly KPIs, entries and exits, churn, acquisition, retention, client profiles and fund-to-fund transition matrices.

Input and output paths come from flags or environment variables, not from the code. No data is included; you supply files in the formats below. It is a generic example, so check the schemas and your own data-governance rules before running it on real client data.

## Setup

```bash
pip install -r requirements.txt
python pipelines.py --help
```

## WAR report

```bash
python pipelines.py war --input ./data/war_input --output ./out/war --start 2024-01-02 --end 2024-06-30
```

Each daily `.xlsx` is read from columns A to I after skipping the first 10 rows (change this with `--usecols` and `--skiprows`). It needs a date column, `Fecha Operación` (`YYYYMMDD` or an Excel date), and a fund-name column, `NOMBRE`; it also uses `Patrimonio`, `COM`, `VEN` and `%` when present. If the same fund and date appear in more than one file, the last one wins.

The workbook holds the consolidated data, outliers by fund and by day (more than two standard deviations from the mean of `%`), descriptive statistics, rankings, the full correlation matrix and pairwise summaries.

Optional sheets:

```bash
python pipelines.py war --input ./data/war_input --output ./out/war \
  --evolution-funds "Fund A" "Fund B" --arima-funds "Fund A" --arima-horizon 15
```

The forecast is an ARIMA(1,1,1) on `Patrimonio`, fitted with statsmodels, over the given number of business days. It is illustrative only: there is no order selection, diagnostics or backtest.

## Client life cycle

```bash
python pipelines.py life --csv ./data/life/data.csv --output ./out/life --first-month-known 2023-11-30
```

The CSV needs four columns: `fecha_contenido` (date as `YYYYMMDD`), `des_produto` (fund name), `nr_unidades` (units held) and `nuc` (numeric client ID). Rows with an invalid date, unit count or ID are dropped, and duplicate client/fund/date rows are summed. Use synthetic client IDs if you share examples.

`--first-month-known` is the first snapshot month. A holding first seen in that month has no earlier history, so the script decides whether it counts as a purchase by looking at the following months.

Every table is written to one Excel workbook (`--excel-name`, default `Funds_Life.xlsx`) and to its own CSV for Power BI.

## Configuration

Flags override these environment variables. [.env.example](.env.example) lists them with their defaults; the script only reads the process environment, so load that file through your shell or scheduler.

| Variable | Used for |
|---|---|
| `WAR_INPUT_DIR`, `WAR_OUTPUT_DIR` | WAR input and output folders |
| `LIFE_INPUT_CSV`, `LIFE_OUTPUT_DIR` | Life-cycle input CSV and output folder |
| `LOG_LEVEL` | Logging level, such as `INFO` or `DEBUG` |

## Limitations

- Input formats are assumed. Missing key columns make the run fail or skip the file, but values are only coerced to numbers and their business meaning is not checked.
- Output goes to Excel, which limits it to spreadsheet-sized data.
- There is no incremental state: every run recomputes the whole period.

## Tests

CI ([quality.yml](.github/workflows/quality.yml)) installs the dependencies, compiles the code, runs `python pipelines.py --help` and the helper tests:

```bash
python -m unittest discover -s tests -v
```

## Licence

[MIT](LICENSE).
