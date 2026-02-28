# Run Airflow with correct paths for Windows (SQLite needs absolute path).
# Usage: .\run_airflow.ps1   (run from this directory, with venv activated)

$ProjectRoot = $PSScriptRoot
$DbPath = "sqlite:///" + ($ProjectRoot -replace "\\", "/") + "/airflow.db"

$env:AIRFLOW_HOME = $ProjectRoot
$env:AIRFLOW__DATABASE__SQL_ALCHEMY_CONN = $DbPath
$env:AIRFLOW__CORE__DAGS_FOLDER = "$ProjectRoot/dags"

& "$ProjectRoot\venv\Scripts\python.exe" -m airflow standalone
