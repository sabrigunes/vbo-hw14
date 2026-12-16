"""
dirty_store_transactions pipeline (CI/CD):
- Airflow bu dosyayı GitDagBundle ile GitHub'daki main dalından okur (CI).
- DAG 2 dakikada bir çalışır; main'deki commit değişmediyse kendini atlar.
  Yani main'e merge = pipeline otomatik çalışır (CD). Elle tetiklenirse her zaman çalışır.
- Uygulama kodu (dataops_demo/) repodan alınıp scp ile spark_client'a kopyalanır,
  SSHOperator ile orada çalıştırılır. Elle kopyalama yok.
"""
import hashlib
import subprocess
from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import DAG, Variable, task
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.ssh.operators.ssh import SSHOperator

REPO_ROOT = Path(__file__).resolve().parent.parent   # bundle içindeki repo kökü
APP_DIR = REPO_ROOT / "dataops_demo"
REMOTE_DIR = "/home/ssh_train/dataops_demo"
SHA_VAR = "dirty_store_last_sha"
SSH_CONN = "spark_ssh_conn"


def current_version() -> str:
    """main'deki commit hash'i; git yoksa kod dosyalarının hash'i."""
    try:
        return subprocess.check_output(["git", "-C", str(REPO_ROOT), "rev-parse", "HEAD"], text=True).strip()
    except Exception:
        h = hashlib.sha256()
        for p in sorted(list(APP_DIR.rglob("*.py")) + [Path(__file__)]):
            h.update(p.read_bytes())
        return h.hexdigest()


default_args = {"owner": "sabrigunes", "retries": 1, "retry_delay": timedelta(seconds=15)}

with DAG(
    "dirty_store_pipeline",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="*/2 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["dataops", "homework"],
) as dag:

    @task.short_circuit
    def check_new_commit(**context) -> bool:
        sha = current_version()
        last = Variable.get(SHA_VAR, default=None)
        manual = context["dag_run"].run_type == "manual"
        print(f"current={sha} last={last} manual={manual}")
        return manual or sha != last

    # CD: kodu repodan spark_client'a taşı (sshpass Dockerfile'da kurulu)
    deploy_app = BashOperator(
        task_id="deploy_app",
        bash_command=(
            "sshpass -p Ankara06 scp -o StrictHostKeyChecking=no -r "
            f"{APP_DIR} ssh_train@spark_client:/home/ssh_train/"
        ),
    )

    install_deps = SSHOperator(
        task_id="install_deps",
        ssh_conn_id=SSH_CONN,
        command=f"pip install --user -q -r {REMOTE_DIR}/requirements.txt",
        cmd_timeout=600,
    )

    ensure_raw_data = SSHOperator(
        task_id="ensure_raw_data",
        ssh_conn_id=SSH_CONN,
        command=f"cd {REMOTE_DIR} && python3 upload_raw.py",
    )

    clean_and_load = SSHOperator(
        task_id="clean_and_load",
        ssh_conn_id=SSH_CONN,
        command=f"cd {REMOTE_DIR} && python3 clean_transactions.py",
        cmd_timeout=600,
    )

    @task
    def save_version():
        Variable.set(SHA_VAR, current_version())

    check_new_commit() >> deploy_app >> install_deps >> ensure_raw_data >> clean_and_load >> save_version()
