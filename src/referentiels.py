"""Données de référence : zones de taxi, météo horaire, calendrier.

    python referentiels.py
"""
import holidays
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from commun import REFERENCE, Tables, creer_spark, remplacer_table

JOURS = ["lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi", "dimanche"]


def charger_zones(spark: SparkSession, t: Tables) -> DataFrame:
    zones = (spark.read.option("header", True).csv(f"{REFERENCE}/taxi_zone_lookup.csv")
             .select(F.col("LocationID").cast("int").alias("zone_id"), F.col("Zone").alias("zone"),
                     F.col("Borough").alias("arrondissement")))
    if spark.catalog.tableExists(f"delta.`{t.dim_zone}`"):
        return spark.read.format("delta").load(t.dim_zone)
    zones.write.format("delta").mode("overwrite").save(t.dim_zone)
    remplacer_table(zones, "serving.zones")
    return zones


def charger_meteo(spark: SparkSession, t: Tables) -> DataFrame:
    """Relevés de Central Park (NOAA). Les heures d'origine sont en UTC, celles des courses en heure de New York."""
    def mesure(colonne: str, rang: int, echelle: float, manquant: str):
        texte = F.split(colonne, ",")[rang]
        return F.when(texte != manquant, texte.cast("double") / echelle)

    releves = (spark.read.option("header", True).csv(f"{REFERENCE}/meteo_*.csv")
               .where(F.trim("REPORT_TYPE") == "FM-15")   # un relevé régulier par heure
               .select(F.date_trunc("hour", F.from_utc_timestamp(F.to_timestamp("DATE"), "America/New_York")).alias("heure"),
                       mesure("TMP", 0, 10, "+9999").alias("temperature_c"),
                       mesure("AA1", 1, 10, "9999").alias("pluie_mm"),
                       mesure("WND", 3, 10, "9999").alias("vent_ms")))
    meteo = (releves.groupBy("heure")
             .agg(F.avg("temperature_c").alias("temperature_c"),
                  F.coalesce(F.max("pluie_mm"), F.lit(0.0)).alias("pluie_mm"), F.avg("vent_ms").alias("vent_ms")))
    meteo.coalesce(1).write.format("delta").mode("overwrite").save(t.silver_meteo)
    return meteo


def calendrier(spark: SparkSession, debut, fin) -> DataFrame:
    """Une ligne par heure, de debut à fin comprises."""
    feries = holidays.country_holidays("US", subdiv="NY", years=range(debut.year, fin.year + 1))
    jours_feries = [d.isoformat() for d in feries]
    heure = F.hour("heure")
    return (spark.sql(f"SELECT explode(sequence(TIMESTAMP '{debut}', TIMESTAMP '{fin}', INTERVAL 1 HOUR)) AS heure")
            .select("heure", F.to_date("heure").alias("jour"), F.date_format("heure", "yyyy-MM").alias("mois"),
                    (F.weekday("heure") + 1).alias("num_jour"),
                    F.element_at(F.array(*map(F.lit, JOURS)), F.weekday("heure") + 1).alias("jour_semaine"),
                    heure.alias("heure_jour"),
                    F.when(heure < 6, "1. nuit (0 h - 6 h)").when(heure < 10, "2. matin (6 h - 10 h)")
                    .when(heure < 16, "3. journée (10 h - 16 h)").when(heure < 20, "4. soir (16 h - 20 h)")
                    .otherwise("5. soirée (20 h - 24 h)").alias("tranche"),
                    (F.weekday("heure") >= 5).alias("week_end"),
                    F.date_format("heure", "yyyy-MM-dd").isin(jours_feries).alias("ferie")))


def charger_temps(spark: SparkSession, t: Tables) -> DataFrame:
    """Dimension temps : de la première à la dernière heure de Gold."""
    bornes = spark.read.format("delta").load(t.demande).agg(F.min("heure").alias("debut"), F.max("heure").alias("fin")).first()
    if bornes.debut is None:
        raise SystemExit("Aucune course dans Gold : lancer d'abord flux.py.")
    temps = calendrier(spark, bornes.debut, bornes.fin)
    temps.coalesce(1).write.format("delta").mode("overwrite").save(t.dim_temps)
    return temps


if __name__ == "__main__":
    spark, tables = creer_spark("referentiels"), Tables()
    print("zones :", charger_zones(spark, tables).count())
    print("heures de météo :", charger_meteo(spark, tables).count())
    print("heures du calendrier :", charger_temps(spark, tables).count())
    spark.stop()
