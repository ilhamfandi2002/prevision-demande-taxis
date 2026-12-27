"""Durées de conservation et droit à l'effacement.

    python rgpd.py conserver                    supprime les données trop anciennes (lancé par Airflow)
    python rgpd.py effacer 42                   efface toutes les traces du chauffeur 42 dans la plateforme

Avec Delta Lake, DELETE retire les lignes de la table, mais les anciens fichiers restent : VACUUM les détruit vraiment.
"""
import argparse
import os
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from commun import Tables, creer_spark, postgres
from flux import pseudonyme

JOURS_BRONZE = int(os.getenv("CONSERVATION_BRONZE_JOURS", "90"))
JOURS_SUIVI = int(os.getenv("CONSERVATION_SUIVI_JOURS", "365"))
HEURES_VACUUM = 168   # minimum conseillé par Delta : un flux en cours peut encore lire les anciens fichiers


def conserver(spark, t: Tables) -> None:
    limite = F.date_sub(F.current_date(), JOURS_BRONZE)
    for nom, chemin, colonne in (("bronze.courses", t.bronze_courses, "jour_ingestion"),
                                 ("bronze.chauffeurs", t.bronze_chauffeurs, "jour_ingestion"),
                                 ("silver.quarantaine", t.quarantaine, "ingere_le")):
        if not DeltaTable.isDeltaTable(spark, chemin):
            continue
        table = DeltaTable.forPath(spark, chemin)
        table.delete(F.col(colonne) < limite)
        supprimees = table.history(1).first()
        nombre = supprimees["operationMetrics"].get("numDeletedRows", "0") if supprimees["operation"] == "DELETE" else "0"
        print(f"{nom} : {nombre} lignes de plus de {JOURS_BRONZE} jours supprimées")
    for chemin in (t.bronze_courses, t.bronze_chauffeurs, t.quarantaine, t.silver_courses, t.silver_chauffeurs, t.demande,
                   t.cube, t.variables, t.previsions):
        if DeltaTable.isDeltaTable(spark, chemin):
            DeltaTable.forPath(spark, chemin).vacuum(HEURES_VACUUM)
    with postgres() as cur:
        for table in ("suivi.lots", "suivi.regles"):
            condition = ("termine_le < now() - %s * interval '1 day'" if table == "suivi.lots" else
                         "NOT EXISTS (SELECT 1 FROM suivi.lots l WHERE l.version = suivi.regles.version AND l.lot = suivi.regles.lot)")
            cur.execute(f"DELETE FROM {table} WHERE {condition}", (JOURS_SUIVI,) if table == "suivi.lots" else None)


def effacer(spark, t: Tables, chauffeur: int) -> None:
    cle = spark.createDataFrame([(chauffeur,)], "chauffeur_id int").select(pseudonyme().alias("cle")).first().cle
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    for nom, chemin in (("bronze.chauffeurs", t.bronze_chauffeurs), ("silver.chauffeurs", t.silver_chauffeurs)):
        table = DeltaTable.forPath(spark, chemin)
        avant = table.toDF().where(F.col("cle_chauffeur") == cle).count()
        table.delete(F.col("cle_chauffeur") == cle)
        table.vacuum(0)   # destruction immédiate : arrêter le flux continu avant
        print(f"{nom} : {avant} lignes effacées")
    with postgres() as cur:
        cur.execute("DELETE FROM serving.chauffeurs WHERE cle_chauffeur = %s", (cle,))
        print(f"serving.chauffeurs : {cur.rowcount} ligne effacée")
    print(f"Fait le {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC. Supprimer aussi la ligne dans l'application (ops.chauffeurs) "
          "AVANT cette commande ; Kafka l'oublie à la fin de sa durée de conservation.")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("action", choices=["conserver", "effacer"])
    p.add_argument("chauffeur", type=int, nargs="?")
    a = p.parse_args()
    if a.action == "effacer" and a.chauffeur is None:
        p.error("indiquer le numéro du chauffeur")
    spark = creer_spark("rgpd")
    conserver(spark, Tables()) if a.action == "conserver" else effacer(spark, Tables(), a.chauffeur)
    spark.stop()
