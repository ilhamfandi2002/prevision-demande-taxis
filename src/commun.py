"""Réglages partagés : Spark avec Delta Lake, emplacements des tables, PostgreSQL."""
import json
import os
from contextlib import contextmanager
from pathlib import Path

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame, SparkSession

RACINE = Path(__file__).resolve().parent.parent
LAKE = os.getenv("LAKE", "/lake")
KAFKA = os.getenv("KAFKA", "kafka:9092")
REFERENCE = os.getenv("REFERENCE", "/data/reference")
VERSION_ACTIVE = "v1"   # version utilisée par le cube, le modèle et les tableaux de bord


def logiques() -> dict:
    return json.loads((RACINE / "config/logiques.json").read_text(encoding="utf-8"))


class Tables:
    """Emplacements des tables Delta. Bronze est commun ; Silver et Gold existent une fois par version de la logique."""

    def __init__(self, version: str = VERSION_ACTIVE, lake: str = LAKE):
        self.version = version
        self.bronze_courses = f"{lake}/bronze/courses"
        self.bronze_chauffeurs = f"{lake}/bronze/chauffeurs"
        self.silver_courses = f"{lake}/{version}/silver/courses"
        self.quarantaine = f"{lake}/{version}/silver/quarantaine"
        self.silver_chauffeurs = f"{lake}/silver/chauffeurs"
        self.silver_meteo = f"{lake}/silver/meteo"
        self.dim_zone = f"{lake}/gold/dim_zone"
        self.dim_temps = f"{lake}/gold/dim_temps"
        self.demande = f"{lake}/{version}/gold/demande_horaire"
        self.cube = f"{lake}/gold/cube_demande"
        self.variables = f"{lake}/gold/variables_ml"
        self.previsions = f"{lake}/gold/previsions"
        self.reprise = f"{lake}/reprise/{version}"


def creer_spark(nom: str) -> SparkSession:
    coeurs = os.getenv("SPARK_COEURS", "2")
    spark = (SparkSession.builder.appName(nom)
             .master(os.getenv("SPARK_MASTER", f"local[{coeurs}]"))
             .config("spark.driver.memory", os.getenv("SPARK_MEMOIRE", "1500m"))
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             # Les heures des courses sont des heures locales de New York, sans fuseau : aucune conversion.
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.sources.parallelPartitionDiscovery.parallelism", "8")   # par défaut 10 000 : VACUUM prendrait des minutes
             .config("spark.databricks.delta.snapshotPartitions", "2")
             .config("spark.databricks.delta.optimizeWrite.enabled", "true")
             .config("spark.databricks.delta.autoCompact.enabled", "true")
             .config("spark.ui.enabled", "false")
             .config("spark.ui.showConsoleProgress", "false")
             .config("spark.sql.execution.arrow.pyspark.enabled", "true")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


@contextmanager
def postgres():
    """Une connexion : tout est validé à la fin, ou rien en cas d'erreur."""
    connexion = psycopg2.connect(host=os.environ["PG_HOST"], dbname=os.environ["PG_DB"], user=os.environ["PG_USER"],
                                 password=os.environ["PG_PASSWORD"])
    try:
        with connexion, connexion.cursor() as cur:
            yield cur
    finally:
        connexion.close()


def remplacer_table(df: DataFrame, table: str, ou: str = "true", params: tuple = ()) -> int:
    """Remplace dans PostgreSQL les lignes visées par « ou ». Les lecteurs voient l'ancien contenu jusqu'à la fin."""
    lignes = [tuple(l) for l in df.collect()]
    with postgres() as cur:
        cur.execute(f"DELETE FROM {table} WHERE {ou}", params)
        if lignes:
            execute_values(cur, f"INSERT INTO {table} ({', '.join(df.columns)}) VALUES %s", lignes, page_size=5000)
    return len(lignes)
