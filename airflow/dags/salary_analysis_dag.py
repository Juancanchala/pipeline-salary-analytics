#!/usr/bin/env python3
"""
DAG de Airflow para Pipeline de Análisis de Salarios
Autor: Juan Camilo Canchala - contacto.dlogia@gmail.com
Descripción: Orquesta el pipeline completo ETL con Dataproc, Spark y BigQuery
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateClusterOperator,
    DataprocSubmitJobOperator,
    DataprocDeleteClusterOperator
)
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryCheckOperator,
    BigQueryCreateEmptyDatasetOperator
)
from airflow.providers.google.cloud.sensors.bigquery import BigQueryTableExistenceSensor
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago

# Configuración del proyecto
PROJECT_ID = "salary-analytics-pipeline"
REGION = "us-central1"
CLUSTER_NAME = "salary-processing-cluster"
DATASET_ID = "salary_analytics"
BUCKET_NAME = "us-east1-salary-analytics-c-2fa78a11-bucket"

# Configuración del cluster Dataproc
CLUSTER_CONFIG = {
    "master_config": {
        "num_instances": 1,
        "machine_type_uri": "n1-standard-2",
        "disk_config": {"boot_disk_type": "pd-standard", "boot_disk_size_gb": 50},
    },
    "worker_config": {
        "num_instances": 2,
        "machine_type_uri": "n1-standard-2",
        "disk_config": {"boot_disk_type": "pd-standard", "boot_disk_size_gb": 50},
    },
    "software_config": {
        "image_version": "2.0-debian10",
        "properties": {
            "spark:spark.sql.adaptive.enabled": "true",
            "spark:spark.sql.adaptive.coalescePartitions.enabled": "true"
        }
    }
}

# Job de PySpark
PYSPARK_JOB = {
    "reference": {"job_id": "salary-analysis-job"},
    "placement": {"cluster_name": CLUSTER_NAME},
    "pyspark_job": {
        "main_python_file_uri": f"gs://{BUCKET_NAME}/scripts/process_salary_data_simple.py",
        "args": [],
        "jar_file_uris": [],
        "python_file_uris": [],
        "properties": {
            "spark.jars.packages": "com.google.cloud.spark:spark-bigquery-with-dependencies_2.12:0.28.0"
        }
    },
}

# Argumentos por defecto del DAG
default_args = {
    "owner": "juan-canchala",
    "depends_on_past": False,
    "start_date": days_ago(1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "project_id": PROJECT_ID,
}

# Definición del DAG
dag = DAG(
    "salary_analysis_pipeline",
    default_args=default_args,
    description="Pipeline completo de análisis de salarios con Spark y BigQuery",
    schedule_interval="@daily",
    max_active_runs=1,
    catchup=False,
    tags=["salary", "analytics", "spark", "bigquery", "etl"],
)

def send_completion_email(**context):
    """Envía email de notificación al completar el pipeline"""
    import subprocess
    import os
    
    try:
        # Ejecutar script de email
        result = subprocess.run([
            "python3", 
            f"gs://{BUCKET_NAME}/scripts/send_organized_email.py"
        ], capture_output=True, text=True, cwd="/tmp")
        
        if result.returncode == 0:
            print("✅ Email de resultados enviado exitosamente")
        else:
            print(f"⚠️ Error enviando email: {result.stderr}")
            
    except Exception as e:
        print(f"❌ Excepción enviando email: {e}")

def validate_data_quality(**context):
    """Valida la calidad de los datos procesados"""
    from google.cloud import bigquery
    
    client = bigquery.Client(project=PROJECT_ID)
    
    # Verificar conteo de registros
    query_count = f"""
    SELECT COUNT(*) as total_records
    FROM `{PROJECT_ID}.{DATASET_ID}.salary_data_processed`
    """
    
    result = client.query(query_count).to_dataframe()
    total_records = result.iloc[0]['total_records']
    
    print(f"📊 Total de registros procesados: {total_records}")
    
    # Verificar que hay datos en cada nivel de experiencia
    query_experience = f"""
    SELECT experience_level, COUNT(*) as count
    FROM `{PROJECT_ID}.{DATASET_ID}.salary_data_processed`
    GROUP BY experience_level
    """
    
    exp_result = client.query(query_experience).to_dataframe()
    print("📈 Distribución por experiencia:")
    print(exp_result.to_string(index=False))
    
    # Validaciones de calidad
    if total_records < 1000:
        raise ValueError(f"❌ Muy pocos registros procesados: {total_records}")
    
    if len(exp_result) < 3:
        raise ValueError("❌ Faltan niveles de experiencia en los datos")
    
    print("✅ Validaciones de calidad de datos completadas")

# ============================================================================
# DEFINICIÓN DE TAREAS
# ============================================================================

# 1. Crear dataset BigQuery si no existe
create_dataset = BigQueryCreateEmptyDatasetOperator(
    task_id="create_bigquery_dataset",
    dataset_id=DATASET_ID,
    project_id=PROJECT_ID,
    exists_ok=True,
    dag=dag,
)

# 2. Crear cluster Dataproc
create_cluster = DataprocCreateClusterOperator(
    task_id="create_dataproc_cluster",
    project_id=PROJECT_ID,
    cluster_config=CLUSTER_CONFIG,
    region=REGION,
    cluster_name=CLUSTER_NAME,
    dag=dag,
)

# 3. Verificar que el script PySpark existe en GCS
check_pyspark_script = BashOperator(
    task_id="check_pyspark_script_exists",
    bash_command=f"gsutil ls gs://{BUCKET_NAME}/scripts/process_salary_data_simple.py",
    dag=dag,
)

# 4. Ejecutar job PySpark en Dataproc
run_pyspark_job = DataprocSubmitJobOperator(
    task_id="run_salary_analysis_job",
    job=PYSPARK_JOB,
    project_id=PROJECT_ID,
    region=REGION,
    dag=dag,
)

# 5. Verificar que las tablas fueron creadas
check_processed_table = BigQueryTableExistenceSensor(
    task_id="check_processed_table_exists",
    project_id=PROJECT_ID,
    dataset_id=DATASET_ID,
    table_id="salary_data_processed",
    timeout=300,
    poke_interval=30,
    dag=dag,
)

check_experience_table = BigQueryTableExistenceSensor(
    task_id="check_experience_table_exists",
    project_id=PROJECT_ID,
    dataset_id=DATASET_ID,
    table_id="salary_by_experience",
    timeout=300,
    poke_interval=30,
    dag=dag,
)

# 6. Validar calidad de datos
validate_data = PythonOperator(
    task_id="validate_data_quality",
    python_callable=validate_data_quality,
    dag=dag,
)

# 7. Ejecutar consultas de análisis y generar Top 10
run_top10_analysis = BashOperator(
    task_id="generate_top10_analysis",
    bash_command=f"""
    cd /tmp && \
    gsutil cp gs://{BUCKET_NAME}/scripts/send_organized_email.py . && \
    python3 send_organized_email.py
    """,
    dag=dag,
)

# 8. Enviar notificación por email
send_email_notification = PythonOperator(
    task_id="send_completion_email",
    python_callable=send_completion_email,
    dag=dag,
)

# 9. Eliminar cluster Dataproc (siempre se ejecuta, incluso si fallan tareas anteriores)
delete_cluster = DataprocDeleteClusterOperator(
    task_id="delete_dataproc_cluster",
    project_id=PROJECT_ID,
    cluster_name=CLUSTER_NAME,
    region=REGION,
    trigger_rule="all_done",  # Se ejecuta siempre
    dag=dag,
)

# 10. Verificación final del pipeline
final_validation = BigQueryCheckOperator(
    task_id="final_pipeline_validation",
    sql=f"""
    SELECT COUNT(*) as total
    FROM `{PROJECT_ID}.{DATASET_ID}.salary_data_processed`
    WHERE salary_in_usd > 0
    """,
    use_legacy_sql=False,
    dag=dag,
)

# ============================================================================
# DEFINICIÓN DE DEPENDENCIAS
# ============================================================================

# Flujo principal del pipeline
create_dataset >> create_cluster
create_cluster >> check_pyspark_script
check_pyspark_script >> run_pyspark_job

# Validaciones post-procesamiento
run_pyspark_job >> [check_processed_table, check_experience_table]
[check_processed_table, check_experience_table] >> validate_data

# Análisis y notificaciones
validate_data >> run_top10_analysis
run_top10_analysis >> send_email_notification

# Validación final y limpieza
send_email_notification >> final_validation
final_validation >> delete_cluster

# Limpieza de emergencia (se ejecuta siempre)
run_pyspark_job >> delete_cluster