# Stage 6 — Airflow Pipeline (TrendScope)

This folder contains the **TrendScope NLP pipeline** DAG for Apache Airflow.

## DAG: `nlp_trend_pipeline`

| Task               | Description                                      |
|--------------------|--------------------------------------------------|
| `scrape_data`      | Scrape product listings from Hacker News Show HN |
| `preprocess_data`  | Clean and tokenize raw data → `products_clean.csv` |
| `generate_features`| Build vocab, BoW, unigrams, bigrams              |
| `compute_statistics`| Generate `reports/trend_summary.txt`            |
| `dvc_push`         | Version outputs with DVC and push to remote      |

**Dependencies:**  
`scrape_data` → `preprocess_data` → `generate_features` → `compute_statistics` → `dvc_push`

**Features:** retries (2–3 per task), task logging, execution timeouts, **manual trigger only** (`schedule=None`).

---

## Running the pipeline

### 1. Point Airflow at this project

Set Airflow’s DAGs folder to this project’s `dags` directory. For example in `airflow.cfg` or env:

```bash
export AIRFLOW__CORE__DAGS_FOLDER="D:/8th Semester/.../trend_intelligence_pipeline/trend_intelligence_pipeline/dags"
```

Or run the scheduler from the **project root** (parent of `dags/`) and set:

```bash
export AIRFLOW__CORE__DAGS_FOLDER="%CD%/dags"
```

Ensure the **project root** (the directory that contains `src/`, `data/`, `dvc.yaml`) is the same as the parent of `dags/`, so that DAG code can resolve `PROJECT_ROOT` correctly.

### 2. Start Airflow

From the **project root** (the folder that contains `dags/`, `src/`, `run_airflow.ps1`):

**Option A — use the helper script (recommended on Windows):**

```powershell
.\run_airflow.ps1
```

The script sets `AIRFLOW_HOME` and an absolute SQLite DB path so Airflow starts without the "Cannot use relative path" error.

**Option B — set env vars yourself:**

```powershell
.\venv\Scripts\Activate.ps1
$env:AIRFLOW_HOME = (Get-Location).Path
$env:AIRFLOW__DATABASE__SQL_ALCHEMY_CONN = "sqlite:///" + (Get-Location).Path.Replace("\","/") + "/airflow.db"
airflow standalone
```

If you're in the parent directory, first `cd trend_intelligence_pipeline`, then run the commands above.

**Note:** Airflow is not officially supported on Windows; it is tested on Linux/macOS. If you hit path or process issues, run it in **WSL2** or a Linux container.

### 3. Trigger the DAG manually

1. Open the Airflow UI (e.g. http://localhost:8080).
2. Find the DAG **nlp_trend_pipeline**.
3. Turn the DAG **ON** (toggle if needed).
4. Click **Trigger DAG** (play button) to run the pipeline once.

Runs are manual only; for a scheduled run set `schedule` in the DAG to e.g. `"@daily"`.

---

## Optional: DVC remote

The `dvc_push` task runs `dvc push`. To push to a remote (e.g. DagsHub), configure it first:

```bash
dvc remote add -d origin <your-remote-url>
```

If no remote is configured, `dvc push` will log a warning but the task will still succeed.
