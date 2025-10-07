from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

try:
    from pyspark.sql import SparkSession
    from delta import configure_spark_with_delta_pip
    SPARK_AVAILABLE = True
except ImportError:
    SPARK_AVAILABLE = False

# --------------------------------------------------------------------
# CONFIGURAÇÕES GERAIS
# --------------------------------------------------------------------
MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "cursolab"
MINIO_SECRET_KEY = "cursolab"
REFINED_PATH = "s3a://refined/movies/"

POSTGRES_URL = "jdbc:postgresql://postgres:5432/netflix"
POSTGRES_USER = "airflow"
POSTGRES_PASSWORD = "airflow"

VIEWS_TO_PROCESS = {
    "v1_titles_by_type": "titles_by_type",
    "v2_top10_countries": "top10_countries",
    "v3_avg_duration": "avg_duration_by_type",
    "v4_titles_by_year": "titles_by_year",
    "v5_longest_descriptions": "longest_descriptions"
}

# --------------------------------------------------------------------
# FUNÇÃO DE PROCESSAMENTO
# --------------------------------------------------------------------
def process_refined_to_postgres():
    if not SPARK_AVAILABLE:
        raise RuntimeError("Módulos PySpark ou Delta não encontrados. Verifique a instalação.")

    builder = (
        SparkSession.builder.appName("RefinedToPostgres_Delta")
        .config(
            "spark.jars",
            "/opt/spark/jars/hadoop-aws-3.3.4.jar,"
            "/opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar,"
            "/opt/spark/jars/postgresql-42.7.2.jar"
        )
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    pg_properties = {
        "user": POSTGRES_USER,
        "password": POSTGRES_PASSWORD,
        "driver": "org.postgresql.Driver"
    }

    print("Iniciando carga da camada Refined (Delta) para o PostgreSQL...")

    for view_path, table_name in VIEWS_TO_PROCESS.items():
        try:
            full_path = f"{REFINED_PATH}{view_path}"
            print(f"Lendo dados de: {full_path}")
            
            df = spark.read.format("delta").load(full_path)
            
            print(f"Escrevendo dados na tabela PostgreSQL: {table_name}")
            
            df.write.jdbc(
                url=POSTGRES_URL,
                table=table_name,
                mode="overwrite",
                properties=pg_properties
            )
            print(f"Tabela '{table_name}' carregada com sucesso!")
        
        except Exception as e:
            print(f"Erro ao processar '{view_path}' para a tabela '{table_name}': {e}")
            raise e

    print("Processo de carga para o PostgreSQL concluído.")
    spark.stop()

# --------------------------------------------------------------------
# DAG AIRFLOW
# --------------------------------------------------------------------
with DAG(
    dag_id="refined_delta_to_postgres",
    default_args={
        "owner": "Fia",
        "start_date": datetime(2025, 10, 4),
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "depends_on_past": False,
    },
    schedule=None,
    catchup=False,
    tags=["pyspark", "airflow", "postgres", "serving", "delta"],
    doc_md="DAG para carregar dados da camada Refined (Delta/MinIO) para o PostgreSQL."
) as dag:

    start = PythonOperator(
        task_id="start",
        python_callable=lambda: print("Iniciando pipeline Refined (Delta) -> PostgreSQL"),
    )

    process = PythonOperator(
        task_id="process_refined_to_postgres",
        python_callable=process_refined_to_postgres,
    )

    end = PythonOperator(
        task_id="end",
        python_callable=lambda: print("Pipeline Refined (Delta) -> PostgreSQL finalizado com sucesso"),
    )

    start >> process >> end