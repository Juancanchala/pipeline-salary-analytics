# 🚀 Pipeline de Datos con Airflow, Spark y BigQuery

## 📋 Descripción del Proyecto

Este proyecto implementa un pipeline de datos completo en Google Cloud Platform que procesa un dataset real de salarios en la industria tecnológica. El pipeline está orquestado con Apache Airflow y utiliza PySpark para el procesamiento de datos, almacenando los resultados en BigQuery para análisis posterior.

### 🎯 Objetivos Cumplidos

- ✅ **Orquestación automatizada** con Apache Airflow
- ✅ **Procesamiento distribuido** usando PySpark en Dataproc
- ✅ **Gestión eficiente de recursos** (creación/eliminación automática de clusters)
- ✅ **Análisis de datos** respondiendo preguntas de negocio específicas
- ✅ **Almacenamiento analítico** en BigQuery
- ✅ **Notificaciones automáticas** por email con resultados
- ✅ **Pipeline ETL completo** desde ingesta hasta entrega

## 🏗️ Arquitectura del Sistema

```mermaid
graph TD
    A[Google Drive CSV] --> B[Cloud Storage Staging]
    B --> C[Dataproc Cluster]
    C --> D[PySpark Processing]
    D --> E[BigQuery Tables]
    E --> F[Email Notification]
    G[Airflow DAG] --> B
    G --> C
    G --> D
    G --> E
    G --> F
    G --> H[Cluster Cleanup]
```

### 🛠️ Componentes Tecnológicos

| Componente | Servicio GCP | Propósito |
|------------|--------------|-----------|
| **Orquestación** | Cloud Composer (Airflow) | Coordinación de tareas y dependencias |
| **Procesamiento** | Dataproc | Cluster Spark para transformación de datos |
| **Almacenamiento** | Cloud Storage | Staging area para datasets |
| **Data Warehouse** | BigQuery | Almacenamiento analítico y consultas |
| **Notificaciones** | Gmail SMTP | Entrega de resultados por email |

## 📊 Resultados Reales Obtenidos

### Dataset Procesado
- **Fuente**: Dataset público de salarios tech
- **Registros procesados**: 147,398 posiciones validadas
- **Formato**: CSV con información salarial detallada
- **Campos clave**: `job_title`, `experience_level`, `salary_in_usd`, `company_location`

### Análisis Implementados

1. **Salario promedio por nivel de experiencia** (`EN`, `MI`, `SE`, `EX`)
2. **Top 10 cargos con mayor salario promedio**
3. **Identificación de salarios máximo y mínimo** con detalles
4. **Top 10 salarios individuales más altos** con contexto completo

### Métricas de Éxito
- **147,398 registros** procesados exitosamente
- **4 análisis diferentes** implementados
- **Automatización completa** sin intervención manual
- **Gestión eficiente** de recursos cloud
- **Entrega de valor** mediante insights de datos

## 📖 Artículo Técnico

Lee el caso de estudio completo en Medium: [Automatizando un Pipeline de Datos con Airflow, PySpark y BigQuery: Un Caso Real en GCP](https://medium.com/@juan.canchala/automatizando-un-pipeline-de-datos-con-airflow-pyspark-y-bigquery-un-caso-real-en-gcp-986b4ac48ad6)

## 🚀 Estructura del Proyecto

```
salary-analytics-pipeline/
├── airflow/
│   └── dags/
│       └── salary_analysis_dag.py     # DAG principal de Airflow
├── config/
│   └── pipeline_config.yaml          # Configuración del pipeline
├── scripts/
│   ├── send_organized_email.py       # Script de notificación
│   └── test_top10_queries.py         # Validador de consultas
├── spark/
│   └── process_salary_data.py        # Script PySpark principal
├── reports/
│   └── reporte_ejecutivo_salarios.html # Reporte generado
├── docs/
│   └── ARCHITECTURE.md               # Documentación técnica
├── requirements.txt                  # Dependencias Python
└── README.md                         # Esta documentación
```

## ⚙️ Configuración e Instalación

### Pre-requisitos

1. **Cuenta Google Cloud** con los siguientes APIs habilitados:
   - Compute Engine API
   - Dataproc API
   - BigQuery API
   - Cloud Storage API
   - Cloud Composer API

2. **Servicios configurados**:
   ```bash
   gcloud config set project salary-analytics-pipeline
   gcloud auth login
   ```

### Variables de Entorno

```bash
export PROJECT_ID="salary-analytics-pipeline"
export REGION="us-central1"
export CLUSTER_NAME="salary-processing-cluster"
export DATASET_ID="salary_analytics"
```

### Dependencias Python

```bash
pip install -r requirements.txt
```

## 🔧 Ejecución del Pipeline

### 1. Configuración Inicial

```bash
# Configurar proyecto
gcloud config set project salary-analytics-pipeline

# Verificar servicios activos
gcloud services list --enabled
```

### 2. Ejecución Manual del Pipeline

```bash
# Crear cluster Dataproc (si no existe)
gcloud dataproc clusters create salary-processing-cluster \
    --region=us-central1 \
    --num-masters=1 \
    --num-workers=2 \
    --worker-machine-type=n1-standard-2 \
    --image-version=2.0-debian10

# Ejecutar job PySpark
gcloud dataproc jobs submit pyspark \
    gs://us-east1-salary-analytics-c-2fa78a11-bucket/scripts/process_salary_data.py \
    --cluster=salary-processing-cluster \
    --region=us-central1

# Extraer resultados finales
python3 scripts/send_organized_email.py
```

### 3. Ejecución Automática via Airflow

El pipeline se ejecuta automáticamente según el schedule definido en el DAG:

```python
default_args = {
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'salary_analysis_pipeline',
    default_args=default_args,
    schedule_interval='@daily',  # Ejecución diaria
    catchup=False
)
```

## 📈 Resultados y Tablas BigQuery

### Tablas Generadas

| Tabla | Descripción | Registros |
|-------|-------------|-----------|
| `salary_data_processed` | Dataset completo limpio | 147,398 |
| `salary_by_experience` | Agregación por nivel de experiencia | 4 |
| `top_jobs` | Análisis por tipo de trabajo | Variable |

### Consultas de Ejemplo

```sql
-- Top 10 salarios por experiencia
SELECT experience_level, avg_salary, total_positions 
FROM `salary-analytics-pipeline.salary_analytics.salary_by_experience` 
ORDER BY avg_salary DESC;

-- Cargos mejor pagados
SELECT job_title, avg_salary, total_positions 
FROM `salary-analytics-pipeline.salary_analytics.top_jobs` 
ORDER BY avg_salary DESC LIMIT 10;
```

## 📧 Sistema de Notificaciones

El pipeline envía automáticamente un reporte HTML por email con:

- **Resumen ejecutivo** con estadísticas clave
- **Tablas formateadas** con todos los análisis
- **Insights principales** y conclusiones
- **Evidencia técnica** del procesamiento exitoso

### Configuración Email

```python
EMAIL_CONFIG = {
    'smtp_server': 'smtp.gmail.com',
    'smtp_port': 587,
    'sender_email': '${EMAIL_SENDER}',      # Variable de entorno
    'recipient_email': '${EMAIL_RECIPIENT}' # Variable de entorno
}
```

## 🔍 Monitoreo y Troubleshooting

### Verificación de Estados

```bash
# Estado del cluster
gcloud dataproc clusters describe salary-processing-cluster --region=us-central1

# Jobs en ejecución
gcloud dataproc jobs list --region=us-central1 --cluster=salary-processing-cluster

# Logs de BigQuery
bq ls -d salary-analytics-pipeline:salary_analytics
```

### Logs Principales

- **Airflow**: Cloud Composer console
- **Dataproc**: Cloud Logging con filtros por cluster
- **BigQuery**: Query history en la consola
- **Pipeline**: Logs locales del sistema

## 💰 Gestión de Costos

### Optimizaciones Implementadas

- **Clusters efímeros**: Creación/eliminación automática
- **Instancias apropiadas**: `n1-standard-2` para balance costo/performance
- **Storage optimizado**: Lifecycle policies en Cloud Storage
- **Scheduling inteligente**: Ejecución en horarios de bajo costo

### Estimación de Costos Mensuales

| Servicio | Costo Estimado (USD/mes) |
|----------|-------------------------|
| Dataproc | $50-80 (uso intermitente) |
| BigQuery | $5-10 (queries + storage) |
| Cloud Storage | $1-5 |
| Cloud Composer | $100-150 |
| **Total** | **~$156-245** |

## 🏆 Evidencias de Funcionamiento

1. **Tablas BigQuery pobladas** con 147,398 registros reales
2. **Emails automáticos** con resultados formateados
3. **Clusters Dataproc** funcionando correctamente
4. **Pipeline Airflow** ejecutándose según schedule
5. **Artículo técnico publicado** documentando el proceso

## 🚀 Próximos Pasos y Mejoras

### Posibles Extensiones

- **Dashboard en Looker Studio** para visualización interactiva
- **Alertas inteligentes** basadas en umbrales salariales
- **ML Pipeline** para predicción de salarios
- **API REST** para consulta de resultados
- **Multi-cloud deployment** (AWS, Azure)

### Escalabilidad

- **Datasets más grandes**: Optimización para TB de datos
- **Real-time processing**: Stream processing con Dataflow
- **Multiple sources**: Integración con APIs externas
- **Data governance**: Implementación de políticas de datos

## 👥 Autor y Contacto

### Información del Proyecto

- **Autor**: Juan Camilo Canchala
- **Email**: contacto.dlogia@gmail.com
- **Proyecto GCP**: `salary-analytics-pipeline`
- **Artículo**: [Medium - Pipeline de Datos con GCP](https://medium.com/@juan.canchala/automatizando-un-pipeline-de-datos-con-airflow-pyspark-y-bigquery-un-caso-real-en-gcp-986b4ac48ad6)

### Tecnologías Utilizadas

![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache_Spark-FFFFFF?style=for-the-badge&logo=apachespark&logoColor=#E35A16)
![Apache Airflow](https://img.shields.io/badge/Apache_Airflow-017CEE?style=for-the-badge&logo=Apache%20Airflow&logoColor=white)
![Google Cloud](https://img.shields.io/badge/Google_Cloud-4285F4?style=for-the-badge&logo=google-cloud&logoColor=white)
![BigQuery](https://img.shields.io/badge/BigQuery-669DF6?style=for-the-badge&logo=googlebigquery&logoColor=white)

---

## 📄 Licencia

Este proyecto fue desarrollado con fines educativos como parte del curso de Ingeniería de Datos.

---

**🎯 Proyecto completado exitosamente - Pipeline de Datos funcionando en producción con 147,398 registros procesados**