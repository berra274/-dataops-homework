from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG
from airflow.providers.ssh.operators.ssh import SSHOperator


with DAG(
    dag_id="dataops_pipeline",
    description="RustFS to PostgreSQL DataOps pipeline",
    start_date=datetime(2026, 12, 17, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "berra",
        "retries": 1,
        "retry_delay": timedelta(minutes=1)
    },
    tags=["dataops", "rustfs", "postgresql", "ssh"]
) as dag:

    run_etl = SSHOperator(
        task_id="clean_and_load_transactions",
        ssh_conn_id="spark_ssh_conn",
        conn_timeout=30,
        cmd_timeout=600,
        command=r"""
set -e

source "$HOME/.dataops_env"

REPO="$HOME/dataops_repository"
URL="https://github.com/berra274/-dataops-homework.git"

if [ ! -d "$REPO/.git" ]; then
    git clone --branch main "$URL" "$REPO"
fi

cd "$REPO"

git fetch origin main

COMMIT="{{ dag_run.conf.get('commit_sha', '') }}"

if [ -z "$COMMIT" ]; then
    COMMIT=$(git rev-parse origin/main)
fi

if ! [[ "$COMMIT" =~ ^[0-9a-f]{40}$ ]]; then
    echo "Invalid commit SHA"
    exit 1
fi

git merge-base --is-ancestor "$COMMIT" origin/main
git checkout --detach "$COMMIT"

echo "Deployed commit:"
git rev-parse HEAD

if [ ! -d "$HOME/dataops_venv" ]; then
    python -m venv --system-site-packages "$HOME/dataops_venv"
fi

source "$HOME/dataops_venv/bin/activate"

python -m pip install -r requirements.txt

python scripts/clean_transactions.py
"""
    )
