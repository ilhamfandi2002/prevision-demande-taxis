# Une seule image pour Airflow, Spark, MLflow et les scripts : moins de disque et de téléchargements.
FROM eclipse-temurin:17-jre AS java

FROM apache/airflow:3.4.1-python3.12

COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk

USER root
RUN mkdir -p /lake /mlflow /opt/plateforme && chown -R airflow:0 /lake /mlflow /opt/plateforme
USER airflow

# Spark et le ML vivent dans leur propre Python : leurs bibliothèques ne se mélangent pas à celles d'Airflow.
COPY requirements.txt /tmp/requirements.txt
RUN python -m venv /opt/plateforme/python \
 && /opt/plateforme/python/bin/pip install --no-cache-dir -r /tmp/requirements.txt

# Connecteurs Spark : Delta Lake et Kafka, téléchargés une fois pour toutes.
COPY telecharger_jars.py /tmp/telecharger_jars.py
RUN /opt/plateforme/python/bin/python /tmp/telecharger_jars.py

ENV PYTHONPATH=/opt/plateforme/src \
    PYTHONDONTWRITEBYTECODE=1 \
    PYSPARK_PYTHON=/opt/plateforme/python/bin/python \
    GX_ANALYTICS_ENABLED=false
