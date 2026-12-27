"""Prévision du nombre de courses par zone pour l'heure suivante, avec Spark MLlib et MLflow.

    python modele.py variables        prépare les variables (feature engineering)
    python modele.py entrainer        compare trois modèles, évalue le meilleur, le promeut s'il le mérite
    python modele.py prevoir          prévoit l'heure suivante avec le modèle promu (« champion »)

Les données sont coupées dans le temps, jamais au hasard : on n'utilise pas le futur pour prévoir le passé.
    entraînement (70 %)  |  validation (15 %, choix du modèle)  |  test (15 %, note finale)
"""
import argparse
import os
from datetime import timedelta

import mlflow
from mlflow.exceptions import MlflowException
from mlflow.tracking import MlflowClient
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from commun import Tables, creer_spark, postgres, remplacer_table
from referentiels import calendrier

NOM_MODELE = "demande_prochaine_heure"
ZONES_INCONNUES = [264, 265]   # « Unknown » et « Outside of NYC » : aucune décision possible
VARIABLES = ["estimation", "il_y_a_1h", "il_y_a_2h", "il_y_a_3h", "il_y_a_24h", "il_y_a_1_semaine",
             "hausse_veille", "hausse_semaine", "moyenne_24h", "moyenne_7j",
             "heure_sin", "heure_cos", "num_jour", "week_end", "ferie", "temperature_c", "pluie_mm", "vent_ms"]
RECETTE = "ecart a l'estimation, 18 variables"   # à changer si les variables ou la cible changent
REFERENCE = "il_y_a_1_semaine"   # prévision naïve à battre : la même heure, une semaine avant


def derniere_heure_complete(spark: SparkSession, t: Tables):
    """La dernière heure est souvent en cours : l'apprendre comme complète fausserait le modèle."""
    courses = spark.read.format("delta").load(t.silver_courses)
    dernier_jour = courses.agg(F.max("jour")).first()[0]
    dernier = courses.where(F.col("jour") == F.lit(dernier_jour)).agg(F.max("depart")).first()[0]
    heure = dernier.replace(minute=0, second=0, microsecond=0)
    return heure if dernier.minute >= 59 else heure - timedelta(hours=1)


def construire_variables(demande: DataFrame, zones: DataFrame, temps: DataFrame, meteo: DataFrame, fin) -> DataFrame:
    """Une ligne par zone et par heure de « temps », y compris les heures sans course (0). Après fin, la cible reste vide."""
    grille = (zones.where(~F.col("zone_id").isin(ZONES_INCONNUES)).select("zone_id")
              .crossJoin(temps))
    # La cible de l'heure à prévoir reste vide, même si quelques courses de cette heure sont déjà arrivées.
    complete = (grille.join(demande.select(F.col("secteur").cast("int").alias("zone_id"), "heure", "courses"),
                            ["zone_id", "heure"], "left")
                .withColumn("courses", F.when(F.col("heure") <= F.lit(fin), F.coalesce("courses", F.lit(0)).cast("double"))))
    passe = Window.partitionBy("zone_id").orderBy("heure")
    # Météo connue au moment de prévoir : celle de l'heure d'avant.
    meteo_connue = meteo.select((F.col("heure") + F.expr("INTERVAL 1 HOUR")).alias("heure"), "temperature_c", "pluie_mm", "vent_ms")
    avec_meteo = complete.join(F.broadcast(meteo_connue), "heure", "left")
    return (avec_meteo
            .withColumn("il_y_a_1h", F.lag("courses", 1).over(passe))
            .withColumn("il_y_a_2h", F.lag("courses", 2).over(passe))
            .withColumn("il_y_a_3h", F.lag("courses", 3).over(passe))
            .withColumn("il_y_a_24h", F.lag("courses", 24).over(passe))
            .withColumn("il_y_a_1_semaine", F.lag("courses", 168).over(passe))
            # De combien la demande a varié à cette heure-là la veille et il y a une semaine : prévoit la pointe du matin.
            .withColumn("hausse_veille", F.col("il_y_a_24h") - F.lag("courses", 25).over(passe))
            .withColumn("hausse_semaine", F.col("il_y_a_1_semaine") - F.lag("courses", 169).over(passe))
            # Point de départ du modèle : l'heure d'avant, plus la variation habituelle. Le modèle apprend seulement l'écart.
            .withColumn("estimation", F.greatest(F.col("il_y_a_1h") + F.col("hausse_semaine"), F.lit(0.0)))
            .withColumn("moyenne_24h", F.avg("courses").over(passe.rowsBetween(-24, -1)))
            .withColumn("moyenne_7j", F.avg("courses").over(passe.rowsBetween(-168, -1)))
            .withColumn("heure_sin", F.sin(2 * F.pi() * F.col("heure_jour") / 24))
            .withColumn("heure_cos", F.cos(2 * F.pi() * F.col("heure_jour") / 24))
            .withColumn("week_end", F.col("week_end").cast("double")).withColumn("ferie", F.col("ferie").cast("double"))
            # Un relevé manquant garde la dernière valeur connue.
            .withColumns({c: F.coalesce(F.last(c, ignorenulls=True).over(passe), F.lit(0.0))
                          for c in ("temperature_c", "pluie_mm", "vent_ms")})
            .where(F.col("hausse_semaine").isNotNull())   # il faut une semaine de passé
            .select("zone_id", "heure", "courses", *VARIABLES))


def variables_depuis(spark: SparkSession, t: Tables, debut, fin) -> DataFrame:
    """Variables de debut jusqu'à l'heure qui suit fin."""
    lire = spark.read.format("delta").load
    return construire_variables(lire(t.demande).where(F.col("heure") >= F.lit(debut)), lire(t.dim_zone),
                                calendrier(spark, debut, fin + timedelta(hours=1)), lire(t.silver_meteo), fin)


def preparer(spark: SparkSession, t: Tables) -> None:
    lire = spark.read.format("delta").load
    fin = derniere_heure_complete(spark, t)
    debut = lire(t.demande).agg(F.min("heure")).first()[0]
    variables_depuis(spark, t, debut, fin) \
        .coalesce(4).write.format("delta").mode("overwrite").option("overwriteSchema", True).save(t.variables)
    print(f"{lire(t.variables).count():,} lignes de variables, jusqu'à {fin}")


def couper(df: DataFrame) -> tuple[DataFrame, DataFrame, DataFrame, list]:
    heures = [l.heure for l in df.select("heure").distinct().orderBy("heure").collect()]
    if len(heures) < 200:
        raise SystemExit(f"{len(heures)} heures utilisables : il faut au moins un mois de courses pour entraîner le modèle.")
    a, b = heures[int(len(heures) * 0.70)], heures[int(len(heures) * 0.85)]
    h = F.col("heure")
    return df.where(h < a), df.where((h >= a) & (h < b)), df.where(h >= b), [heures[0], a, b, heures[-1]]


def candidats() -> dict:
    commun = {"featuresCol": "variables", "labelCol": "ecart", "predictionCol": "ecart_prevu"}
    return {
        "regression_lineaire": LinearRegression(regParam=0.1, **commun),
        "foret_aleatoire": RandomForestRegressor(numTrees=30, maxDepth=10, featureSubsetStrategy="0.6", seed=42, **commun),
        "gradient_boosting": GBTRegressor(maxIter=40, maxDepth=6, stepSize=0.1, seed=42, **commun),
    }


def chaine(modele) -> Pipeline:
    return Pipeline(stages=[VectorAssembler(inputCols=VARIABLES, outputCol="variables"), modele])


def ajuster(modele, df: DataFrame):
    return chaine(modele).fit(df.withColumn("ecart", F.col("courses") - F.col("estimation")))


def appliquer(modele, df: DataFrame) -> DataFrame:
    prevu = F.col("estimation") + F.col("ecart_prevu")
    return modele.transform(df).withColumn("prevu", F.greatest(prevu, F.lit(0.0)))   # jamais de courses négatives


def mesurer(df: DataFrame, colonne: str = "prevu") -> dict[str, float]:
    return {m: RegressionEvaluator(labelCol="courses", predictionCol=colonne, metricName=m).evaluate(df)
            for m in ("mae", "rmse", "r2")}


def champion(client: MlflowClient):
    try:
        return client.get_model_version_by_alias(NOM_MODELE, "champion")
    except MlflowException:
        return None


def charger(version):
    return mlflow.spark.load_model(f"models:/{NOM_MODELE}/{version.version}")


def experience() -> None:
    nom = "prevision-demande"
    if mlflow.get_experiment_by_name(nom) is None:
        mlflow.create_experiment(nom, artifact_location=os.getenv("MLFLOW_ARTEFACTS", "file:///mlflow/artefacts"))
    mlflow.set_experiment(nom)


def entrainer(spark: SparkSession, t: Tables) -> None:
    donnees = spark.read.format("delta").load(t.variables).where("courses IS NOT NULL").repartition(4).persist()
    apprentissage, validation, test, bornes = couper(donnees)
    experience()
    with mlflow.start_run(run_name="entrainement") as parent:
        mlflow.log_params({"debut": bornes[0], "debut_validation": bornes[1], "debut_test": bornes[2], "fin": bornes[3],
                           "variables": ", ".join(VARIABLES), "lignes": donnees.count()})
        notes = {}
        for nom, modele in candidats().items():
            with mlflow.start_run(run_name=nom, nested=True):
                resultat = mesurer(appliquer(ajuster(modele, apprentissage), validation))
                mlflow.log_params({p.name: v for p, v in modele.extractParamMap().items() if "Col" not in p.name})
                mlflow.log_metrics({f"validation_{k}": v for k, v in resultat.items()})
                notes[nom] = resultat["mae"]
                print(f"{nom} : MAE {resultat['mae']:.2f}, RMSE {resultat['rmse']:.2f} sur la validation", flush=True)

        meilleur = min(notes, key=notes.get)
        final = ajuster(candidats()[meilleur], apprentissage.union(validation))
        evaluation = appliquer(final, test).persist()
        note, naive = mesurer(evaluation), mesurer(evaluation, REFERENCE)
        mlflow.set_tags({"modele": meilleur, "recette": RECETTE})
        mlflow.log_metrics({f"test_{k}": v for k, v in note.items()} | {f"reference_{k}": v for k, v in naive.items()})
        if hasattr(final.stages[-1], "featureImportances"):
            importances = dict(zip(VARIABLES, map(float, final.stages[-1].featureImportances.toArray())))
            mlflow.log_dict(dict(sorted(importances.items(), key=lambda x: -x[1])), "importance_variables.json")

        client = MlflowClient()
        ancien = champion(client)
        # Un ancien modèle construit autrement ne peut pas être rejoué sur les variables d'aujourd'hui.
        comparable = ancien is not None and client.get_run(ancien.run_id).data.tags.get("recette") == RECETTE
        ancienne_mae = mesurer(appliquer(charger(ancien), test))["mae"] if comparable else None
        promu = note["mae"] < naive["mae"] and (ancienne_mae is None or note["mae"] <= ancienne_mae)
        info = mlflow.spark.log_model(final, artifact_path="modele", registered_model_name=NOM_MODELE,
                                      pip_requirements=["pyspark==3.5.8"])
        if promu:
            client.set_registered_model_alias(NOM_MODELE, "champion", info.registered_model_version)
        mlflow.set_tag("promu", promu)

        print(f"{meilleur} sur le test : MAE {note['mae']:.2f}, RMSE {note['rmse']:.2f}, R² {note['r2']:.3f} ; "
              f"référence : MAE {naive['mae']:.2f} ; {'promu' if promu else 'non promu'}")
        with postgres() as cur:
            cur.execute("INSERT INTO suivi.modeles (run_id, modele, mae, rmse, r2, mae_reference, promu) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                        (parent.info.run_id, meilleur, note["mae"], note["rmse"], note["r2"], naive["mae"], promu))
        if promu:
            publier(evaluation, "evaluation", meilleur, t)


def publier(df: DataFrame, usage: str, modele: str, t: Tables) -> int:
    lignes = df.select(F.lit(usage).alias("usage"), "zone_id", "heure", "prevu", F.col(REFERENCE).alias("reference"),
                       F.col("courses").alias("reel"), F.lit(modele).alias("modele"))
    (lignes.coalesce(1).write.format("delta").mode("overwrite").partitionBy("usage")
     .option("replaceWhere", f"usage = '{usage}'").save(t.previsions))
    return remplacer_table(lignes, "serving.previsions", "usage = %s", (usage,))


class Prevision:
    """Prévoit l'heure suivante. Le modèle reste en mémoire : dans le flux continu, il sert à chaque nouvelle heure."""

    def __init__(self, spark: SparkSession, t: Tables):
        self.spark, self.t, self.client = spark, t, MlflowClient()
        self.version, self.modele, self.nom, self.heure = None, None, "", None

    def actualiser(self) -> bool:
        """Charge le modèle promu, s'il a changé. Renvoie False s'il n'y en a pas encore."""
        version = champion(self.client)
        if version is not None and version.version != self.version:
            nom = self.client.get_run(version.run_id).data.tags["modele"]
            self.version, self.modele, self.nom, self.heure = version.version, charger(version), f"{nom} (version {version.version})", None
        return self.modele is not None

    def prevoir(self) -> str:
        if not self.actualiser():
            return "aucun modèle promu : lancer d'abord « modele.py entrainer »"
        fin = derniere_heure_complete(self.spark, self.t)
        if fin == self.heure:
            return ""
        # Une semaine de passé suffit pour calculer les variables de l'heure suivante.
        a_prevoir = variables_depuis(self.spark, self.t, fin - timedelta(hours=168), fin).where(F.col("heure") > F.lit(fin))
        nombre = publier(appliquer(self.modele, a_prevoir), "prochaine_heure", self.nom, self.t)
        self.heure = fin
        return f"{nombre} zones prévues pour {fin + timedelta(hours=1)}, {self.nom}"


def prevoir(spark: SparkSession, t: Tables) -> None:
    prevision = Prevision(spark, t)
    message = prevision.prevoir()
    print(message)
    if prevision.modele is None:
        raise SystemExit(1)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("action", choices=["variables", "entrainer", "prevoir"])
    action = p.parse_args().action
    spark, tables = creer_spark(f"modele-{action}"), Tables()
    {"variables": preparer, "entrainer": entrainer, "prevoir": prevoir}[action](spark, tables)
    spark.stop()
