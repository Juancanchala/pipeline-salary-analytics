#!/usr/bin/env python3
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, trim, regexp_replace, avg, max, min, count, desc, row_number
from pyspark.sql.window import Window

def create_spark_session():
    spark = SparkSession.builder \
        .appName("SalaryAnalyticsPipeline") \
        .config("spark.jars.packages", "com.google.cloud.spark:spark-bigquery-with-dependencies_2.12:0.28.0") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark

def main():
    print("INICIANDO PIPELINE SIMPLIFICADO")
    spark = create_spark_session()
    
    try:
        # Leer CSV directamente desde GCS
        print("Leyendo CSV desde GCS...")
        df = spark.read \
            .option("header", "true") \
            .option("inferSchema", "true") \
            .csv("gs://us-east1-salary-analytics-c-2fa78a11-bucket/data/salary_data.csv")
        
        print(f"Total registros: {df.count()}")
        print(f"Columnas: {df.columns}")
        df.show(5)
        
        # Limpiar datos básico
        df_clean = df.filter(
            col('salary_in_usd').isNotNull() & 
            (col('salary_in_usd') > 0) & 
            (col('salary_in_usd') < 1000000)
        )
        
        # Agregar descripción de experiencia
        if 'experience_level' in df_clean.columns:
            df_clean = df_clean.withColumn(
                'experience_level_desc',
                when(col('experience_level') == 'EN', 'Entry Level')
                .when(col('experience_level') == 'MI', 'Mid Level')
                .when(col('experience_level') == 'SE', 'Senior Level')
                .when(col('experience_level') == 'EX', 'Executive Level')
                .otherwise('Unknown')
            )
        
        print(f"Registros después de limpieza: {df_clean.count()}")
        
        # Análisis 1: Salario por experiencia
        print("ANÁLISIS: Salario por experiencia")
        salary_by_exp = df_clean.groupBy('experience_level', 'experience_level_desc') \
            .agg(avg('salary_in_usd').alias('avg_salary'), count('*').alias('count')) \
            .orderBy(desc('avg_salary'))
        salary_by_exp.show()
        
        # Análisis 2: Top 10 trabajos mejor pagados
        print("ANÁLISIS: Top 10 trabajos mejor pagados")
        top_jobs = df_clean.groupBy('job_title') \
            .agg(avg('salary_in_usd').alias('avg_salary'), count('*').alias('count')) \
            .filter(col('count') >= 2) \
            .orderBy(desc('avg_salary'))
        top_jobs.show(10)
        
        # Guardar en BigQuery
        print("Guardando en BigQuery...")
        
        # Datos procesados
        df_clean.write \
            .format("bigquery") \
            .option("table", "salary-analytics-pipeline.salary_analytics.salary_data_processed") \
            .option("temporaryGcsBucket", "us-east1-salary-analytics-c-2fa78a11-bucket") \
            .mode("overwrite") \
            .save()
        
        # Análisis por experiencia
        salary_by_exp.write \
            .format("bigquery") \
            .option("table", "salary-analytics-pipeline.salary_analytics.salary_by_experience") \
            .option("temporaryGcsBucket", "us-east1-salary-analytics-c-2fa78a11-bucket") \
            .mode("overwrite") \
            .save()
        
        # Top trabajos
        top_jobs.write \
            .format("bigquery") \
            .option("table", "salary-analytics-pipeline.salary_analytics.top_jobs") \
            .option("temporaryGcsBucket", "us-east1-salary-analytics-c-2fa78a11-bucket") \
            .mode("overwrite") \
            .save()
        
        print("PIPELINE COMPLETADO EXITOSAMENTE!")
        
    except Exception as e:
        print(f"Error en pipeline: {e}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
