"""Le chemin unique de l'architecture Kappa : Kafka -> Bronze -> contrôle qualité -> Silver -> Gold.

    python flux.py --mode rattrapage                 traite ce qui attend dans Kafka, puis s'arrête (lancé par Airflow)
    python flux.py --mode continu                    ne s'arrête pas : temps réel
    python flux.py --mode rattrapage --version v2    REJEU : relit Kafka depuis le début avec une autre logique

L'historique et le temps réel passent par le même code. Chaque lot peut être refait sans créer de doublon.
"""
import argparse
import fcntl
import os
import shutil
import time
from pathlib import Path

from delta.tables import DeltaTable
from psycopg2.extras import execute_values
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from commun import KAFKA, LAKE, VERSION_ACTIVE, Tables, creer_spark, logiques, postgres
from modele import Prevision
from qualite import charger_regles, controler, raisons
from referentiels import charger_zones

SCHEMA_COURSE = ("depart string, arrivee string, zone_depart int, zone_arrivee int, passagers double, distance double, "
                 "tarif double, montant double, mois_fichier string, _illisible string")
SCHEMA_CDC = ("chauffeur_id int, statut string, zone_id int, modifie_le string, __op string, "
              "__source_ts_ms long, __source_lsn long, __deleted string")
CLE_COURSE = ["depart", "arrivee", "zone_depart", "zone_arrivee", "montant"]


def enregistrer_bronze(lot: DataFrame, chemin: str, application: str, numero: int, partition: str) -> None:
    """Ajout sans perte ni doublon : Delta ignore un lot déjà écrit par la même application."""
    (lot.write.format("delta").mode("append").partitionBy(partition)
     .option("txnAppId", application).option("txnVersion", numero).save(chemin))


def lire_kafka(spark: SparkSession, sujet: str, depuis: str) -> DataFrame:
    return (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("subscribe", sujet)
            .option("startingOffsets", depuis).option("maxOffsetsPerTrigger", os.getenv("MESSAGES_PAR_LOT", "250000"))
            # Une perte de messages doit se voir, jamais passer en silence.
            .option("failOnDataLoss", "true").load())


# ------------------------------------------------------------------------------------------------ courses

def typer(brut: DataFrame) -> DataFrame:
    """Texte JSON -> colonnes typées. Une valeur illisible devient vide et sera signalée par les règles."""
    e = F.from_json("valeur", SCHEMA_COURSE, {"columnNameOfCorruptRecord": "_illisible"})
    return (brut.withColumn("e", e).select("*", "e.*").drop("e")
            .withColumn("lisible", F.col("_illisible").isNull())
            .withColumn("depart", F.to_timestamp("depart")).withColumn("arrivee", F.to_timestamp("arrivee"))
            .withColumn("passagers", F.col("passagers").cast("int"))
            .withColumn("duree_min", (F.col("arrivee").cast("double") - F.col("depart").cast("double")) / 60)
            .withColumn("mois_depart", F.date_format("depart", "yyyy-MM"))
            .drop("_illisible"))


def secteur(decoupage: str) -> Column:
    """LA logique métier qui change entre v1 et v2 : comment découper la ville."""
    if decoupage == "zone":
        return F.col("zone_depart").cast("string")
    if decoupage == "arrondissement":
        return F.coalesce("arrondissement", F.lit("Inconnu"))
    raise ValueError(f"découpage inconnu : {decoupage}")


def nettoyer(valides: DataFrame, zones: DataFrame, decoupage: str) -> DataFrame:
    """Courses conformes, une seule fois chacune dans le lot."""
    return (valides.withColumn("course_id", F.sha2(F.concat_ws("|", *CLE_COURSE), 256))
            .dropDuplicates(["course_id"])
            .join(F.broadcast(zones), F.col("zone_depart") == F.col("zone_id"), "left")
            .select("course_id", "depart", "arrivee", "zone_depart", "zone_arrivee", "passagers", "distance", "tarif",
                    "montant", "duree_min", secteur(decoupage).alias("secteur"),
                    F.date_trunc("hour", "depart").alias("heure"), F.to_date("depart").alias("jour"),
                    "kafka_partition", "kafka_offset"))


def ajouter_a_silver(spark: SparkSession, propres: DataFrame, t: Tables, jours: list) -> int:
    """Insère les courses absentes de Silver. Renvoie combien de courses du lot y sont : les autres étaient des doublons."""
    if not DeltaTable.isDeltaTable(spark, t.silver_courses):
        propres.limit(0).write.format("delta").partitionBy("jour").save(t.silver_courses)
    silver = DeltaTable.forPath(spark, t.silver_courses)
    avant = silver.history(1).first()["version"]
    (silver.alias("t").merge(propres.alias("s"), F.col("t.course_id").eqNullSafe(F.col("s.course_id"))
                             & F.col("t.jour").isin(jours))   # ne relit que les jours concernés
     .whenNotMatchedInsertAll().execute())
    # Delta peut compacter les fichiers juste après : la fusion n'est pas toujours la dernière opération.
    fusion = silver.history(5).where((F.col("version") > avant) & (F.col("operation") == "MERGE")).first()
    inserees = int(fusion["operationMetrics"]["numTargetRowsInserted"]) if fusion else 0
    if inserees == propres.count():
        return inserees
    # Des courses étaient déjà là : vrais doublons, ou même lot refait après une panne ? Le message d'origine le dit.
    return (silver.toDF().where(F.col("jour").isin(jours))
            .join(propres.select("course_id", "kafka_partition", "kafka_offset"),
                  ["course_id", "kafka_partition", "kafka_offset"], "left_semi").count())


def recalculer_gold(spark: SparkSession, propres: DataFrame, t: Tables, jours: list) -> None:
    """Recalcule depuis Silver les heures touchées par le lot. Recalculer, et non additionner : refaire un lot ne fausse rien."""
    touches = propres.select("secteur", "heure").distinct()
    demande = (spark.read.format("delta").load(t.silver_courses).where(F.col("jour").isin(jours))
               .join(F.broadcast(touches), ["secteur", "heure"], "left_semi")
               .groupBy("secteur", "heure")
               .agg(F.count("*").alias("courses"), F.sum("montant").alias("revenu"),
                    F.avg("distance").alias("distance"), F.avg("duree_min").alias("duree"))).persist()
    if not DeltaTable.isDeltaTable(spark, t.demande):
        demande.limit(0).write.format("delta").save(t.demande)
    (DeltaTable.forPath(spark, t.demande).alias("t")
     .merge(demande.alias("s"), "t.secteur = s.secteur AND t.heure = s.heure")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    lignes = [(t.version, *l) for l in demande.collect()]
    demande.unpersist()
    with postgres() as cur:
        execute_values(cur, """
            INSERT INTO serving.demande_horaire (version, secteur, heure, courses, revenu, distance, duree) VALUES %s
            ON CONFLICT (version, secteur, heure) DO UPDATE SET courses = EXCLUDED.courses, revenu = EXCLUDED.revenu,
                distance = EXCLUDED.distance, duree = EXCLUDED.duree, maj_le = now()""", lignes, page_size=5000)


def traiter_courses(spark: SparkSession, t: Tables, zones: DataFrame, decoupage: str, mode: str, regles: list[dict]):
    """Fabrique la fonction appelée par Spark pour chaque lot de messages."""
    prevision = Prevision(spark, t) if mode == "continu" and t.version == VERSION_ACTIVE else None

    def traiter(lot: DataFrame, numero: int) -> None:
        if lot.isEmpty():   # Kafka n'a encore rien reçu
            return
        debut = time.time()
        brut = lot.select(F.col("value").cast("string").alias("valeur"), F.col("partition").alias("kafka_partition"),
                          F.col("offset").alias("kafka_offset"), F.col("timestamp").alias("kafka_le"),
                          F.current_timestamp().alias("ingere_le"), F.lit("kafka:courses.brutes").alias("source"))
        if t.version == VERSION_ACTIVE:   # un rejeu relit Kafka : Bronze contient déjà ces messages
            enregistrer_bronze(brut.withColumn("jour_ingestion", F.to_date("ingere_le")), t.bronze_courses,
                               "flux-courses", numero, "jour_ingestion")
        types = typer(brut).withColumn("raisons", raisons(regles)).persist()
        verdict = controler(types.drop("raisons"), regles)

        bonne = F.size("raisons") == 0
        (types.where(~bonne).select("valeur", "raisons", "kafka_partition", "kafka_offset", "ingere_le")
         .withColumn("lot", F.lit(numero))
         .write.format("delta").mode("append").option("txnAppId", f"quarantaine-{t.version}")
         .option("txnVersion", numero).save(t.quarantaine))
        propres = nettoyer(types.where(bonne), zones, decoupage).persist()
        jours = [l.jour for l in propres.select("jour").distinct().collect()]
        acceptes = 0
        if jours:
            acceptes = ajouter_a_silver(spark, propres, t, jours)
            recalculer_gold(spark, propres, t, jours)

        m = types.agg(F.count("*").alias("recus"), F.count_if(bonne).alias("bons"),
                      F.max("kafka_le").cast("double").alias("kafka"),
                      F.max(F.when(bonne, F.col("depart"))).alias("depart")).first()
        propres.unpersist()
        types.unpersist()
        noter_lot(t.version, numero, mode, m, acceptes, verdict, debut)
        print(f"[{t.version}] lot {numero} {verdict['statut']} : {m.recus} reçues, {acceptes} acceptées, "
              f"{m.recus - m.bons} en quarantaine, {time.time() - debut:.1f} s", flush=True)
        if prevision:   # temps réel : une nouvelle heure terminée donne aussitôt une nouvelle prévision
            message = prevision.prevoir()
            if message:
                print(f"prévision : {message}", flush=True)

    return traiter


def noter_lot(version: str, numero: int, mode: str, m, acceptes: int, verdict: dict, debut: float) -> None:
    with postgres() as cur:
        cur.execute("DELETE FROM suivi.lots WHERE version = %s AND lot = %s", (version, numero))
        cur.execute("DELETE FROM suivi.regles WHERE version = %s AND lot = %s", (version, numero))
        cur.execute("""INSERT INTO suivi.lots (version, lot, mode, recus, acceptes, doublons, quarantaine, statut, duree_s,
                       latence_s, dernier_depart) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                    (version, numero, mode, m.recus, acceptes, m.bons - acceptes, m.recus - m.bons, verdict["statut"],
                     time.time() - debut, time.time() - m.kafka, m.depart))
        execute_values(cur, "INSERT INTO suivi.regles VALUES %s",
                       [(version, numero, r["id"], r["dimension"], r["severite"], r["succes"], r["defauts"])
                        for r in verdict["regles"]])


# --------------------------------------------------------------------------------------------- chauffeurs (CDC)

def pseudonyme() -> Column:
    """Remplace le numéro du chauffeur par une empreinte. Sans le sel secret, on ne peut pas retrouver le numéro."""
    return F.sha2(F.concat(F.lit(os.environ["SEL_PSEUDONYME"]), F.lit(":"), F.col("chauffeur_id").cast("string")), 256)


def traiter_chauffeurs(spark: SparkSession, t: Tables):
    def traiter(lot: DataFrame, numero: int) -> None:
        changements = (lot.select(F.from_json(F.col("value").cast("string"), SCHEMA_CDC).alias("e"),
                                  F.col("offset").alias("kafka_offset")).select("e.*", "kafka_offset")
                       .where("chauffeur_id IS NOT NULL")
                       .select(pseudonyme().alias("cle_chauffeur"), "statut", "zone_id",
                               F.to_timestamp("modifie_le").alias("modifie_le"), F.col("__op").alias("operation"),
                               (F.coalesce("__deleted", F.lit("false")) == "true").alias("supprime"), "kafka_offset",
                               F.current_timestamp().alias("ingere_le"),
                               F.lit("debezium:ops.chauffeurs").alias("source"))).persist()
        if changements.isEmpty():
            return
        enregistrer_bronze(changements.withColumn("jour_ingestion", F.to_date("ingere_le")), t.bronze_chauffeurs,
                           "flux-chauffeurs", numero, "jour_ingestion")
        recent = Window.partitionBy("cle_chauffeur").orderBy(F.desc("kafka_offset"))
        derniers = (changements.withColumn("rang", F.row_number().over(recent)).where("rang = 1")
                    .select("cle_chauffeur", "statut", "zone_id", "modifie_le", "supprime", "kafka_offset")).persist()
        if not DeltaTable.isDeltaTable(spark, t.silver_chauffeurs):
            derniers.drop("supprime").limit(0).write.format("delta").save(t.silver_chauffeurs)
        (DeltaTable.forPath(spark, t.silver_chauffeurs).alias("t")
         .merge(derniers.alias("s"), "t.cle_chauffeur = s.cle_chauffeur")
         .whenMatchedDelete("s.supprime AND s.kafka_offset > t.kafka_offset")
         .whenMatchedUpdate("s.kafka_offset > t.kafka_offset", {c: f"s.{c}" for c in ("statut", "zone_id", "modifie_le", "kafka_offset")})
         .whenNotMatchedInsert("NOT s.supprime", {c: f"s.{c}" for c in ("cle_chauffeur", "statut", "zone_id", "modifie_le", "kafka_offset")})
         .execute())
        lignes = derniers.collect()
        derniers.unpersist()
        changements.unpersist()
        with postgres() as cur:
            presents = [(l.cle_chauffeur, l.statut, l.zone_id, l.modifie_le) for l in lignes if not l.supprime]
            if presents:
                execute_values(cur, """
                    INSERT INTO serving.chauffeurs (cle_chauffeur, statut, zone_id, modifie_le) VALUES %s
                    ON CONFLICT (cle_chauffeur) DO UPDATE SET statut = EXCLUDED.statut, zone_id = EXCLUDED.zone_id,
                        modifie_le = EXCLUDED.modifie_le, maj_le = now()""", presents)
            partis = [l.cle_chauffeur for l in lignes if l.supprime]
            if partis:
                cur.execute("DELETE FROM serving.chauffeurs WHERE cle_chauffeur = ANY(%s)", (partis,))
        print(f"chauffeurs, lot {numero} : {len(lignes)} chauffeurs mis à jour", flush=True)

    return traiter


# ---------------------------------------------------------------------------------------------------- lancement

def verrouiller(version: str, attendre: bool):
    """Un seul flux à la fois par version. Renvoie None si un autre tourne déjà."""
    Path(LAKE, "verrous").mkdir(parents=True, exist_ok=True)
    fichier = open(Path(LAKE, "verrous", version), "w")
    try:
        fcntl.flock(fichier, fcntl.LOCK_EX | (0 if attendre else fcntl.LOCK_NB))
        return fichier
    except BlockingIOError:
        fichier.close()
        return None


def effacer_version(version: str) -> None:
    """Efface les résultats d'un ancien rejeu, avant de le refaire avec une logique encore différente."""
    if version == VERSION_ACTIVE:
        raise SystemExit(f"{version} est la version active : elle ne peut pas être effacée.")
    for dossier in (Path(LAKE, version), Path(LAKE, "reprise", version)):
        if dossier.exists():
            shutil.rmtree(dossier)
    with postgres() as cur:
        for table in ("serving.demande_horaire", "suivi.lots", "suivi.regles"):
            cur.execute(f"DELETE FROM {table} WHERE version = %s", (version,))


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--mode", choices=["rattrapage", "continu"], default="rattrapage")
    p.add_argument("--version", choices=sorted(logiques()), default=VERSION_ACTIVE)
    p.add_argument("--recommencer", action="store_true", help="efface d'abord les résultats de cette version (jamais v1)")
    a = p.parse_args()

    verrou = verrouiller(a.version, attendre=a.mode == "continu")
    if verrou is None:
        print("Un flux tourne déjà pour cette version : il s'occupe des nouveaux messages.")
        return
    if a.recommencer:
        effacer_version(a.version)

    spark = creer_spark(f"flux-{a.version}")
    t = Tables(a.version)
    zones = charger_zones(spark, t).select("zone_id", "arrondissement")
    rythme = {"processingTime": "5 seconds"} if a.mode == "continu" else {"availableNow": True}
    decoupage = logiques()[a.version]["decoupage"]
    print(f"{a.version} : découpage par {decoupage}, mode {a.mode}", flush=True)
    requetes = [lire_kafka(spark, "courses.brutes", "earliest").writeStream.queryName("courses")
                .foreachBatch(traiter_courses(spark, t, zones, decoupage, a.mode, charger_regles()))
                .option("checkpointLocation", f"{t.reprise}/courses").trigger(**rythme).start()]
    if a.version == VERSION_ACTIVE:
        requetes.append(lire_kafka(spark, "pg.ops.chauffeurs", "earliest").writeStream.queryName("chauffeurs")
                        .foreachBatch(traiter_chauffeurs(spark, t))
                        .option("checkpointLocation", f"{t.reprise}/chauffeurs").trigger(**rythme).start())
    if a.mode == "continu":
        spark.streams.awaitAnyTermination()   # si l'une s'arrête sur une erreur, tout s'arrête et Docker relance
    for requete in requetes:
        requete.awaitTermination()
    spark.stop()


if __name__ == "__main__":
    main()
