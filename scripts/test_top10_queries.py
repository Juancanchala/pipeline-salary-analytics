#!/usr/bin/env python3
"""
VALIDADOR RÁPIDO DE CONSULTAS TOP 10
Prueba las consultas antes de ejecutar el script completo
"""

from google.cloud import bigquery
import pandas as pd

PROJECT_ID = "salary-analytics-pipeline"
DATASET_ID = "salary_analytics"

def test_queries():
    """Prueba rápida de las consultas SQL"""
    client = bigquery.Client(project=PROJECT_ID)
    
    print("🔍 VALIDANDO CONSULTAS PARA TOP 10")
    print("=" * 40)
    
    # 1. Test Top 10 salarios individuales
    print("\n1️⃣ Testing: Top 10 salarios individuales...")
    query1 = f"""
    SELECT 
        job_title,
        salary_in_usd,
        experience_level,
        company_location
    FROM `{PROJECT_ID}.{DATASET_ID}.salary_data_processed`
    ORDER BY salary_in_usd DESC
    LIMIT 10
    """
    
    try:
        result1 = client.query(query1).to_dataframe()
        print(f"✅ Éxito: {len(result1)} registros obtenidos")
        print(f"   Salario más alto: ${result1.iloc[0]['salary_in_usd']:,}")
        print(f"   Cargo más alto: {result1.iloc[0]['job_title']}")
    except Exception as e:
        print(f"❌ Error: {e}")
        return False
    
    # 2. Test Top 10 job titles
    print("\n2️⃣ Testing: Top 10 job titles mejor pagados...")
    query2 = f"""
    SELECT 
        job_title,
        ROUND(AVG(salary_in_usd), 2) as avg_salary,
        COUNT(*) as total_positions
    FROM `{PROJECT_ID}.{DATASET_ID}.salary_data_processed`
    GROUP BY job_title
    HAVING COUNT(*) >= 5
    ORDER BY avg_salary DESC
    LIMIT 10
    """
    
    try:
        result2 = client.query(query2).to_dataframe()
        print(f"✅ Éxito: {len(result2)} cargos obtenidos")
        print(f"   Mejor cargo: {result2.iloc[0]['job_title']}")
        print(f"   Salario promedio: ${result2.iloc[0]['avg_salary']:,.2f}")
    except Exception as e:
        print(f"❌ Error: {e}")
        return False
    
    # 3. Test salarios extremos
    print("\n3️⃣ Testing: Salarios máximo y mínimo...")
    query3 = f"""
    WITH salary_stats AS (
        SELECT 
            MAX(salary_in_usd) as max_salary_value,
            MIN(salary_in_usd) as min_salary_value
        FROM `{PROJECT_ID}.{DATASET_ID}.salary_data_processed`
    )
    SELECT 
        'MÁXIMO' as tipo,
        MAX(salary_in_usd) as salario
    FROM `{PROJECT_ID}.{DATASET_ID}.salary_data_processed`
    UNION ALL
    SELECT 
        'MÍNIMO' as tipo,
        MIN(salary_in_usd) as salario
    FROM `{PROJECT_ID}.{DATASET_ID}.salary_data_processed`
    ORDER BY salario DESC
    """
    
    try:
        result3 = client.query(query3).to_dataframe()
        print(f"✅ Éxito: {len(result3)} valores extremos obtenidos")
        max_salary = result3[result3['tipo'] == 'MÁXIMO']['salario'].iloc[0]
        min_salary = result3[result3['tipo'] == 'MÍNIMO']['salario'].iloc[0]
        print(f"   Salario máximo: ${max_salary:,}")
        print(f"   Salario mínimo: ${min_salary:,}")
    except Exception as e:
        print(f"❌ Error: {e}")
        return False
    
    # 4. Test salarios por experiencia
    print("\n4️⃣ Testing: Salarios por experiencia...")
    query4 = f"""
    SELECT 
        experience_level,
        ROUND(avg_salary, 2) as avg_salary,
        total_count
    FROM `{PROJECT_ID}.{DATASET_ID}.salary_by_experience`
    ORDER BY avg_salary DESC
    """
    
    try:
        result4 = client.query(query4).to_dataframe()
        print(f"✅ Éxito: {len(result4)} niveles de experiencia obtenidos")
        for _, row in result4.iterrows():
            level_name = {
                'EX': 'Executive',
                'SE': 'Senior', 
                'MI': 'Mid-Level',
                'EN': 'Entry'
            }.get(row['experience_level'], row['experience_level'])
            print(f"   {level_name}: ${row['avg_salary']:,.0f} (n={row['total_count']})")
    except Exception as e:
        print(f"❌ Error: {e}")
        return False
    
    print("\n" + "="*40)
    print("🎉 TODAS LAS CONSULTAS FUNCIONAN CORRECTAMENTE")
    print("🚀 Puedes ejecutar extract_top10_and_email.py")
    print("="*40)
    
    # Mostrar preview de datos
    print("\n📋 PREVIEW DE LOS TOP 3 SALARIOS MÁS ALTOS:")
    print("-" * 60)
    for i, row in result1.head(3).iterrows():
        print(f"{i+1:2d}. ${row['salary_in_usd']:>8,} - {row['job_title'][:40]} ({row['experience_level']})")
    
    print(f"\n📊 TOTAL DE REGISTROS EN EL DATASET: {client.query(f'SELECT COUNT(*) as total FROM `{PROJECT_ID}.{DATASET_ID}.salary_data_processed`').to_dataframe().iloc[0]['total']:,}")
    
    return True

if __name__ == "__main__":
    print("🔍 VALIDADOR DE CONSULTAS TOP 10")
    print("Proyecto: salary-analytics-pipeline")
    print("Dataset: salary_analytics")
    print()
    
    try:
        success = test_queries()
        if success:
            print("\n✅ TODO LISTO PARA EJECUTAR EL SCRIPT PRINCIPAL")
        else:
            print("\n❌ HAY ERRORES QUE CORREGIR")
    except Exception as e:
        print(f"\n💥 ERROR GENERAL: {e}")
        print("Verifica:")
        print("1. Que tengas acceso al proyecto GCP")
        print("2. Que las tablas existan en BigQuery") 
        print("3. Que gcloud esté autenticado")