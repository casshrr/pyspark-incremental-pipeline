from datetime import timedelta
import pendulum

from airflow import DAG
from airflow.models import Variable
from airflow.operators.bash import BashOperator

local_tz = pendulum.timezone("Asia/Almaty")

HADOOP_CONF_DIR = Variable.get("HADOOP_CONF_DIR", "/etc/hadoop/conf/")
SPARK_HOME = Variable.get("SPARK_HOME", "/usr/local/spark")

env = {
    "HADOOP_CONF_DIR": HADOOP_CONF_DIR,
    "SPARK_HOME": SPARK_HOME,
}

default_args = {
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="incremental_pipeline_dag",
    default_args=default_args,
    schedule_interval="20 * * * *",
    start_date=pendulum.datetime(2025, 7, 28, tz=local_tz),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    tags=["pyspark", "data-engineering", "incremental-processing"],
) as dag:

    renew_authentication = BashOperator(
        task_id="renew_authentication",
        bash_command="echo 'Authentication renewal placeholder'",
    )

    run_pipeline = BashOperator(
        task_id="run_incremental_pipeline",
        bash_command=(
            "python3 /path/to/offline_param_pipeline.py"
        ),
        env=env,
    )

    renew_authentication >> run_pipelines