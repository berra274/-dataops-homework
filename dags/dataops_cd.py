from datetime import datetime, timezone
import subprocess

from airflow.sdk import DAG, task, Variable
from airflow.providers.standard.operators.trigger_dagrun import (
    TriggerDagRunOperator
)

REPO_URL = "https://github.com/berra274/-dataops-homework.git"

with DAG(
    dag_id="dataops_cd",
    description="Automatically trigger ETL on main branch changes",
    start_date=datetime(2026, 12, 17, tzinfo=timezone.utc),
    schedule="* * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["dataops", "cd", "github"]
) as dag:

    @task
    def get_commit():
        result = subprocess.check_output(
            ["git", "ls-remote", REPO_URL, "refs/heads/main"],
            text=True,
            timeout=30
        )
        sha = result.split()[0]
        print(f"Current main commit: {sha}")
        return sha

    @task.short_circuit
    def detect_change(sha):
        previous_sha = Variable.get(
            "dataops_last_deployed_sha",
            default=""
        )
        print(f"Previous commit: {previous_sha}")
        return sha != previous_sha

    @task
    def save_commit(sha):
        Variable.set("dataops_last_deployed_sha", sha)
        print(f"Successfully processed commit: {sha}")

    commit = get_commit()
    changed = detect_change(commit)

    trigger = TriggerDagRunOperator(
        task_id="trigger_dataops_pipeline",
        trigger_dag_id="dataops_pipeline",
        trigger_run_id="git__{{ ti.xcom_pull(task_ids='get_commit') }}",
        conf={
            "commit_sha": "{{ ti.xcom_pull(task_ids='get_commit') }}"
        },
        wait_for_completion=True,
        reset_dag_run=True,
        poke_interval=15
    )

    saved = save_commit(commit)

    changed >> trigger >> saved
