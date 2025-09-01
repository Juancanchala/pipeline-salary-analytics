#!/usr/bin/env python3
"""
EMAIL EJECUTIVO CORREGIDO - PIPELINE DE DATOS SALARIOS
Diseño corporativo profesional con datos validados
"""

import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from google.cloud import bigquery
from datetime import datetime
import pandas as pd

# Configuración
PROJECT_ID = "salary-analytics-pipeline"
DATASET_ID = "salary_analytics"

EMAIL_CONFIG = {
    'smtp_server': 'smtp.gmail.com',
    'smtp_port': 587,
    'sender_email': 'contacto.dlogia@gmail.com',
    #'sender_password': 'xxxx',
    'recipient_email': 'contacto.dlogia@gmail.com'
}

def extract_corrected_data():
    """Extrae datos con validaciones y correcciones"""
    client = bigquery.Client(project=PROJECT_ID)
    data = {}
    
    print("🔍 Extrayendo datos validados de BigQuery...")
    
    # 1. Top 10 salarios individuales (validando rangos realistas)
    print("   📊 Top 10 salarios individuales (validados)...")
    query1 = f"""
    SELECT 
        job_title,
        salary_in_usd,
        experience_level,
        company_location,
        company_size
    FROM `{PROJECT_ID}.{DATASET_ID}.salary_data_processed`
    WHERE salary_in_usd BETWEEN 50000 AND 1000000  -- Filtrar outliers extremos
    ORDER BY salary_in_usd DESC
    LIMIT 10
    """
    data['individual_salaries'] = client.query(query1).to_dataframe()
    
    # 2. Top 10 cargos mejor pagados (con validaciones de rango)
    print("   🏆 Top 10 cargos mejor pagados (rangos validados)...")
    query2 = f"""
    SELECT 
        job_title,
        ROUND(AVG(salary_in_usd), 0) as avg_salary,
        COUNT(*) as total_positions,
        ROUND(MIN(salary_in_usd), 0) as min_salary,
        ROUND(MAX(salary_in_usd), 0) as max_salary,
        ROUND(STDDEV(salary_in_usd), 0) as std_dev
    FROM `{PROJECT_ID}.{DATASET_ID}.salary_data_processed`
    WHERE salary_in_usd BETWEEN 50000 AND 1000000  -- Filtrar outliers
    GROUP BY job_title
    HAVING COUNT(*) >= 10  -- Mínimo 10 casos para confiabilidad
    ORDER BY avg_salary DESC
    LIMIT 10
    """
    data['top_jobs'] = client.query(query2).to_dataframe()
    
    # 3. Salarios extremos (con validación)
    print("   ⚡ Salarios extremos (validados)...")
    query3 = f"""
    WITH validated_data AS (
        SELECT * FROM `{PROJECT_ID}.{DATASET_ID}.salary_data_processed`
        WHERE salary_in_usd BETWEEN 50000 AND 1000000
    ),
    max_salary AS (
        SELECT 
            'SALARIO MÁXIMO' as category,
            job_title,
            salary_in_usd,
            experience_level,
            company_location,
            company_size
        FROM validated_data
        WHERE salary_in_usd = (SELECT MAX(salary_in_usd) FROM validated_data)
        LIMIT 1
    ),
    min_salary AS (
        SELECT 
            'SALARIO MÍNIMO' as category,
            job_title,
            salary_in_usd,
            experience_level,
            company_location,
            company_size
        FROM validated_data
        WHERE salary_in_usd = (SELECT MIN(salary_in_usd) FROM validated_data)
        LIMIT 1
    )
    SELECT * FROM max_salary
    UNION ALL
    SELECT * FROM min_salary
    ORDER BY salary_in_usd DESC
    """
    data['salary_extremes'] = client.query(query3).to_dataframe()
    
    # 4. Salarios por experiencia
    print("   📈 Salarios por experiencia...")
    query4 = f"""
    SELECT 
        experience_level,
        experience_level_desc,
        ROUND(avg_salary, 0) as avg_salary,
        count as total_count
    FROM `{PROJECT_ID}.{DATASET_ID}.salary_by_experience`
    ORDER BY avg_salary DESC
    """
    data['experience_levels'] = client.query(query4).to_dataframe()
    
    # 5. Estadísticas generales (validadas)
    print("   📋 Estadísticas generales...")
    query5 = f"""
    SELECT 
        COUNT(*) as total_records,
        COUNT(DISTINCT job_title) as unique_jobs,
        COUNT(DISTINCT company_location) as unique_locations,
        ROUND(AVG(salary_in_usd), 0) as overall_avg_salary,
        ROUND(STDDEV(salary_in_usd), 0) as salary_std_dev
    FROM `{PROJECT_ID}.{DATASET_ID}.salary_data_processed`
    WHERE salary_in_usd BETWEEN 50000 AND 1000000
    """
    stats = client.query(query5).to_dataframe().iloc[0]
    data['stats'] = {
        'total_records': int(stats['total_records']),
        'unique_jobs': int(stats['unique_jobs']),
        'unique_locations': int(stats['unique_locations']),
        'overall_avg_salary': int(stats['overall_avg_salary']),
        'salary_std_dev': int(stats['salary_std_dev'])
    }
    
    print("✅ Datos validados extraídos exitosamente")
    return data

def create_executive_email(data):
    """Crea email con diseño ejecutivo corporativo"""
    
    timestamp = datetime.now().strftime("%d/%m/%Y %H:%M")
    
    html = f"""
    <!DOCTYPE html>
    <html lang="es">
    <head>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0">
        <title>Análisis Salarial - Reporte Ejecutivo</title>
        <style>
            body {{ 
                font-family: 'Segoe UI', -apple-system, BlinkMacSystemFont, Roboto, sans-serif; 
                margin: 0; 
                padding: 0; 
                background-color: #f8f9fa; 
                color: #2c3e50;
                line-height: 1.6;
            }}
            .container {{ 
                max-width: 1200px; 
                margin: 0 auto; 
                background: #ffffff; 
                box-shadow: 0 4px 20px rgba(0,0,0,0.08);
            }}
            .header {{ 
                background: linear-gradient(135deg, #2c3e50 0%, #34495e 100%); 
                color: white; 
                padding: 40px 30px; 
                text-align: center;
                border-bottom: 4px solid #3498db;
            }}
            .header h1 {{ 
                margin: 0; 
                font-size: 2.4em; 
                font-weight: 300;
                letter-spacing: -0.5px;
            }}
            .subtitle {{ 
                margin: 15px 0 0 0; 
                opacity: 0.9; 
                font-size: 1.1em; 
                font-weight: 400;
            }}
            .content {{ padding: 40px 30px; }}
            
            /* Executive Summary Cards */
            .executive-summary {{ 
                background: #ecf0f1; 
                padding: 30px; 
                margin-bottom: 40px;
                border-left: 5px solid #2c3e50;
            }}
            .summary-title {{ 
                font-size: 1.4em; 
                font-weight: 600; 
                color: #2c3e50; 
                margin-bottom: 20px;
            }}
            .metrics-grid {{ 
                display: grid; 
                grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); 
                gap: 20px; 
                margin-bottom: 20px;
            }}
            .metric-card {{ 
                background: white; 
                padding: 25px; 
                text-align: center;
                border: 1px solid #bdc3c7;
                border-radius: 4px;
            }}
            .metric-value {{ 
                font-size: 2.2em; 
                font-weight: 700; 
                color: #2c3e50; 
                margin-bottom: 8px;
            }}
            .metric-label {{ 
                color: #7f8c8d; 
                font-size: 0.9em; 
                text-transform: uppercase;
                letter-spacing: 0.5px;
            }}
            
            /* Section Headers */
            .section-header {{ 
                color: #2c3e50; 
                font-size: 1.6em; 
                font-weight: 600;
                margin: 50px 0 25px 0; 
                padding-bottom: 15px;
                border-bottom: 2px solid #34495e;
                display: flex;
                align-items: center;
            }}
            .section-number {{ 
                background: #2c3e50; 
                color: white; 
                width: 35px; 
                height: 35px; 
                border-radius: 50%; 
                display: flex; 
                align-items: center; 
                justify-content: center; 
                margin-right: 15px;
                font-weight: 700;
            }}
            
            /* Professional Tables */
            table {{ 
                width: 100%; 
                border-collapse: collapse; 
                margin: 25px 0 40px 0;
                border: 1px solid #bdc3c7;
            }}
            th {{ 
                background: #34495e; 
                color: white; 
                padding: 18px 15px; 
                text-align: left; 
                font-weight: 600;
                font-size: 0.9em;
                text-transform: uppercase;
                letter-spacing: 0.5px;
            }}
            td {{ 
                padding: 15px; 
                border-bottom: 1px solid #ecf0f1;
                vertical-align: middle;
            }}
            tr:nth-child(even) {{ background-color: #f8f9fa; }}
            tr:hover {{ background-color: #e8f4f8; transition: all 0.2s ease; }}
            
            /* Professional Styling Elements */
            .rank-badge {{ 
                background: #2c3e50; 
                color: white; 
                padding: 6px 12px; 
                border-radius: 3px; 
                font-weight: 600;
                font-size: 0.9em;
            }}
            .salary-amount {{ 
                font-weight: 700; 
                color: #27ae60; 
                font-size: 1.1em;
            }}
            .experience-badge {{ 
                padding: 5px 10px; 
                border-radius: 3px; 
                color: white; 
                font-size: 0.85em; 
                font-weight: 600;
                text-transform: uppercase;
            }}
            .exp-executive {{ background: #8e44ad; }}
            .exp-senior {{ background: #c0392b; }}
            .exp-mid {{ background: #d68910; }}
            .exp-entry {{ background: #229954; }}
            
            /* Highlight Rows */
            .highlight-maximum {{ 
                background: linear-gradient(to right, #d5f4e6, #ffffff) !important;
                border-left: 4px solid #27ae60;
            }}
            .highlight-minimum {{ 
                background: linear-gradient(to right, #fadbd8, #ffffff) !important;
                border-left: 4px solid #e74c3c;
            }}
            
            /* Executive Insights */
            .insights-section {{ 
                background: #2c3e50; 
                color: white; 
                padding: 30px; 
                margin: 40px 0;
            }}
            .insights-title {{ 
                font-size: 1.4em; 
                font-weight: 600; 
                margin-bottom: 20px;
            }}
            .insights-list {{ 
                list-style: none; 
                padding: 0;
            }}
            .insights-list li {{ 
                padding: 8px 0; 
                border-left: 3px solid #3498db; 
                padding-left: 20px; 
                margin-bottom: 12px;
            }}
            
            /* Footer */
            .footer {{ 
                background: #34495e; 
                color: #bdc3c7; 
                padding: 30px; 
                text-align: center;
                font-size: 0.9em;
            }}
            .footer-title {{ 
                color: white; 
                font-weight: 600; 
                margin-bottom: 10px;
            }}
        </style>
    </head>
    <body>
        <div class="container">
            <div class="header">
                <h1>ANÁLISIS SALARIAL EJECUTIVO</h1>
                <p class="subtitle">Pipeline de Datos Corporativo - Resultados Finales</p>
                <p class="subtitle">Generado el {timestamp} | Airflow + Spark + BigQuery</p>
            </div>
            
            <div class="content">
                <div class="executive-summary">
                    <div class="summary-title">RESUMEN EJECUTIVO</div>
                    <div class="metrics-grid">
                        <div class="metric-card">
                            <div class="metric-value">{data['stats']['total_records']:,}</div>
                            <div class="metric-label">Registros Analizados</div>
                        </div>
                        <div class="metric-card">
                            <div class="metric-value">{data['stats']['unique_jobs']}</div>
                            <div class="metric-label">Posiciones Únicas</div>
                        </div>
                        <div class="metric-card">
                            <div class="metric-value">{data['stats']['unique_locations']}</div>
                            <div class="metric-label">Ubicaciones</div>
                        </div>
                        <div class="metric-card">
                            <div class="metric-value">${data['stats']['overall_avg_salary']:,}</div>
                            <div class="metric-label">Salario Promedio</div>
                        </div>
                    </div>
                </div>
    """
    
    # 1. Top 10 Salarios Individuales
    if not data['individual_salaries'].empty:
        html += f"""
                <div class="section-header">
                    <div class="section-number">1</div>
                    TOP 10 SALARIOS INDIVIDUALES MÁS ALTOS
                </div>
                <table>
                    <thead>
                        <tr>
                            <th>Ranking</th>
                            <th>Posición</th>
                            <th>Compensación Anual</th>
                            <th>Nivel</th>
                            <th>Ubicación</th>
                            <th>Organización</th>
                        </tr>
                    </thead>
                    <tbody>
        """
        
        for i, row in data['individual_salaries'].iterrows():
            exp_class = {
                'EX': 'exp-executive', 'SE': 'exp-senior', 'MI': 'exp-mid', 'EN': 'exp-entry'
            }.get(row['experience_level'], 'exp-entry')
            
            exp_label = {
                'EX': 'Executive', 'SE': 'Senior', 'MI': 'Mid-Level', 'EN': 'Entry Level'
            }.get(row['experience_level'], row['experience_level'])
            
            html += f"""
                        <tr>
                            <td><span class="rank-badge">#{i+1}</span></td>
                            <td><strong>{row['job_title']}</strong></td>
                            <td><span class="salary-amount">${row['salary_in_usd']:,}</span></td>
                            <td><span class="experience-badge {exp_class}">{exp_label}</span></td>
                            <td>{row['company_location']}</td>
                            <td>{row['company_size']}</td>
                        </tr>
            """
        
        html += """
                    </tbody>
                </table>
        """
    
    # 2. Top 10 Cargos Mejor Pagados
    if not data['top_jobs'].empty:
        html += f"""
                <div class="section-header">
                    <div class="section-number">2</div>
                    TOP 10 POSICIONES MEJOR COMPENSADAS (PROMEDIO)
                </div>
                <table>
                    <thead>
                        <tr>
                            <th>Ranking</th>
                            <th>Posición</th>
                            <th>Compensación Promedio</th>
                            <th>Muestra</th>
                            <th>Rango Salarial</th>
                        </tr>
                    </thead>
                    <tbody>
        """
        
        for i, row in data['top_jobs'].iterrows():
            html += f"""
                        <tr>
                            <td><span class="rank-badge">#{i+1}</span></td>
                            <td><strong>{row['job_title']}</strong></td>
                            <td><span class="salary-amount">${row['avg_salary']:,.0f}</span></td>
                            <td>{row['total_positions']} posiciones</td>
                            <td>${row['min_salary']:,.0f} - ${row['max_salary']:,.0f}</td>
                        </tr>
            """
        
        html += """
                    </tbody>
                </table>
        """
    
    # 3. Salarios Extremos
    if not data['salary_extremes'].empty:
        html += f"""
                <div class="section-header">
                    <div class="section-number">3</div>
                    COMPENSACIONES EXTREMAS
                </div>
                <table>
                    <thead>
                        <tr>
                            <th>Categoría</th>
                            <th>Posición</th>
                            <th>Compensación</th>
                            <th>Experiencia</th>
                            <th>Ubicación</th>
                        </tr>
                    </thead>
                    <tbody>
        """
        
        for _, row in data['salary_extremes'].iterrows():
            row_class = "highlight-maximum" if "MÁXIMO" in row['category'] else "highlight-minimum"
            html += f"""
                        <tr class="{row_class}">
                            <td><strong>{row['category']}</strong></td>
                            <td>{row['job_title']}</td>
                            <td><span class="salary-amount">${row['salary_in_usd']:,}</span></td>
                            <td>{row['experience_level']}</td>
                            <td>{row['company_location']}</td>
                        </tr>
            """
        
        html += """
                    </tbody>
                </table>
        """
    
    # 4. Análisis por Experiencia
    if not data['experience_levels'].empty:
        html += f"""
                <div class="section-header">
                    <div class="section-number">4</div>
                    COMPENSACIÓN POR NIVEL PROFESIONAL
                </div>
                <table>
                    <thead>
                        <tr>
                            <th>Nivel</th>
                            <th>Descripción</th>
                            <th>Compensación Promedio</th>
                            <th>Muestra Analizada</th>
                        </tr>
                    </thead>
                    <tbody>
        """
        
        for _, row in data['experience_levels'].iterrows():
            html += f"""
                        <tr>
                            <td><strong>{row['experience_level']}</strong></td>
                            <td>{row['experience_level_desc']}</td>
                            <td><span class="salary-amount">${row['avg_salary']:,.0f}</span></td>
                            <td>{row['total_count']:,} registros</td>
                        </tr>
            """
        
        html += """
                    </tbody>
                </table>
        """
    
    # Insights Ejecutivos
    max_salary = data['individual_salaries'].iloc[0]['salary_in_usd'] if not data['individual_salaries'].empty else 0
    top_job = data['top_jobs'].iloc[0]['job_title'] if not data['top_jobs'].empty else "N/A"
    
    html += f"""
                <div class="insights-section">
                    <div class="insights-title">CONCLUSIONES ESTRATÉGICAS</div>
                    <ul class="insights-list">
                        <li><strong>Compensación máxima registrada:</strong> ${max_salary:,} USD - posición de {data['individual_salaries'].iloc[0]['job_title'] if not data['individual_salaries'].empty else 'N/A'}</li>
                        <li><strong>Posición mejor compensada (promedio):</strong> {top_job}</li>
                        <li><strong>Muestra analizada:</strong> {data['stats']['total_records']:,} registros de compensación validados</li>
                        <li><strong>Pipeline de datos:</strong> Procesamiento automatizado exitoso con Airflow, Spark y BigQuery</li>
                        <li><strong>Infraestructura:</strong> Cluster Dataproc gestionado eficientemente para optimización de costos</li>
                    </ul>
                </div>
            </div>
            
            <div class="footer">
                <div class="footer-title">PIPELINE DE DATOS CORPORATIVO</div>
                <p>Análisis generado automáticamente | Airflow + Apache Spark + Google BigQuery</p>
                <p>Infraestructura: Google Cloud Platform | Fecha: {timestamp}</p>
            </div>
        </div>
    </body>
    </html>
    """
    
    return html

def send_executive_email(html_content):
    """Envía email ejecutivo"""
    try:
        msg = MIMEMultipart()
        msg['Subject'] = f'ANÁLISIS SALARIAL EJECUTIVO - Pipeline de Datos [{datetime.now().strftime("%d/%m/%Y")}]'
        msg['From'] = EMAIL_CONFIG['sender_email']
        msg['To'] = EMAIL_CONFIG['recipient_email']
        
        msg.attach(MIMEText(html_content, 'html', 'utf-8'))
        
        print("📧 Conectando al servidor SMTP...")
        server = smtplib.SMTP(EMAIL_CONFIG['smtp_server'], EMAIL_CONFIG['smtp_port'])
        server.starttls()
        server.login(EMAIL_CONFIG['sender_email'], EMAIL_CONFIG['sender_password'])
        
        print("📤 Enviando email ejecutivo...")
        server.send_message(msg)
        server.quit()
        
        print("✅ EMAIL EJECUTIVO ENVIADO EXITOSAMENTE!")
        return True
        
    except Exception as e:
        print(f"❌ Error enviando email: {e}")
        return False

def main():
    """Función principal"""
    print("🏢 GENERANDO REPORTE EJECUTIVO CORPORATIVO")
    print("=" * 50)
    
    try:
        # 1. Extraer datos validados
        data = extract_corrected_data()
        
        # 2. Crear email ejecutivo
        print("\n📧 Creando reporte ejecutivo...")
        html_content = create_executive_email(data)
        
        # 3. Guardar copia local
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"reporte_ejecutivo_salarios_{timestamp}.html"
        with open(filename, 'w', encoding='utf-8') as f:
            f.write(html_content)
        print(f"💾 Reporte guardado: {filename}")
        
        # 4. Enviar email
        email_sent = send_executive_email(html_content)
        
        # 5. Resumen final
        print("\n" + "="*50)
        print("🎯 REPORTE EJECUTIVO COMPLETADO")
        print("="*50)
        
        if email_sent:
            print(f"✅ Email ejecutivo enviado a: {EMAIL_CONFIG['recipient_email']}")
        else:
            print("⚠️  Error en envío, pero archivo HTML guardado")
            
        print(f"📊 Análisis validado con {data['stats']['total_records']:,} registros")
        print(f"📁 Archivo local: {filename}")
        print("🏢 Diseño corporativo aplicado correctamente")
        
        return True
        
    except Exception as e:
        print(f"❌ Error en el proceso: {e}")
        return False

if __name__ == "__main__":
    main()