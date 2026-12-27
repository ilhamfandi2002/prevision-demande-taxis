"""Contrôle qualité, nettoyage, dédoublonnage et logique de découpage."""
import contextlib
import json

import pytest
from pyspark.sql import functions as F

import flux
from commun import Tables
from qualite import charger_regles, controler, raisons

BONNE = {"depart": "2024-01-05T10:00:00", "arrivee": "2024-01-05T10:20:00", "zone_depart": 132, "zone_arrivee": 230,
         "passagers": 1.0, "distance": 15.2, "tarif": 60.0, "montant": 75.5, "mois_fichier": "2024-01"}


def lot(spark, *messages, debut=0):
    lignes = [(m if isinstance(m, str) else json.dumps(m), 0, debut + i) for i, m in enumerate(messages)]
    return flux.typer(spark.createDataFrame(lignes, "valeur string, kafka_partition int, kafka_offset long"))


def zones(spark):
    return spark.createDataFrame([(132, "Queens"), (230, "Manhattan"), (231, "Manhattan")], "zone_id int, arrondissement string")


@pytest.mark.parametrize("defaut, regle", [
    ({"montant": -5.0}, "montant_vraisemblable"),
    ({"montant": 1000.0}, "montant_vraisemblable"),
    ({"montant": None}, "montant_rempli"),
    ({"zone_depart": 999}, "zone_depart_valide"),
    ({"depart": None}, "depart_rempli"),
    ({"depart": "pas une date"}, "depart_rempli"),
    ({"arrivee": "2024-01-05T09:00:00"}, "arrivee_apres_depart"),
    ({"distance": 250.0}, "distance_vraisemblable"),
    ({"depart": "2009-01-05T10:00:00"}, "bon_mois"),
])
def test_chaque_defaut_part_en_quarantaine(spark, defaut, regle):
    ligne = lot(spark, {**BONNE, **defaut}).select(raisons(charger_regles()).alias("r")).first()
    assert ligne.r == [regle]


def test_message_illisible(spark):
    ligne = lot(spark, '{"depart": "coupé').select(raisons(charger_regles()).alias("r")).first()
    assert "message_lisible" in ligne.r


def test_course_normale_et_avertissement_passent(spark):
    df = lot(spark, BONNE, {**BONNE, "passagers": None}, {**BONNE, "montant": 0.01})
    assert [l.r for l in df.select(raisons(charger_regles()).alias("r")).collect()] == [[], [], []]


def test_great_expectations_et_le_tri_comptent_pareil(spark):
    """Le verdict et la quarantaine viennent du même fichier de règles : ils doivent toujours être d'accord."""
    mauvaises = [{**BONNE, "montant": -1.0}, {**BONNE, "zone_depart": 0}, {**BONNE, "arrivee": None}, '{"x',
                 {**BONNE, "distance": -3.0}, {**BONNE, "mois_fichier": "2024-02"}, {**BONNE, "zone_arrivee": 266}]
    df = lot(spark, *[BONNE] * 20, *mauvaises).persist()
    regles = charger_regles()
    verdict = controler(df, regles)
    tri = {l.regle: l["count"] for l in df.select(F.explode(raisons(regles)).alias("regle")).groupBy("regle").count().collect()}
    attendu = {r["id"]: r["defauts"] for r in verdict["regles"] if r["severite"] == "bloquant" and r["defauts"]}
    assert tri == attendu


def test_verdict_selon_le_nombre_de_defauts(spark):
    mauvaise = {**BONNE, "montant": -1.0}
    assert controler(lot(spark, *[BONNE] * 5), charger_regles())["statut"] == "OK"
    assert controler(lot(spark, BONNE, mauvaise), charger_regles())["statut"] == "OK"   # trop peu pour juger
    assert controler(lot(spark, *[BONNE] * 20, *[mauvaise] * 10), charger_regles())["statut"] == "KO"


def test_doublon_elimine_dans_le_lot_et_entre_les_lots(spark, tmp_path):
    t = Tables("v1", str(tmp_path))
    autre = {**BONNE, "montant": 80.0}
    premier = flux.nettoyer(lot(spark, BONNE, BONNE), zones(spark), "zone")
    assert premier.count() == 1
    jours = [l.jour for l in premier.select("jour").distinct().collect()]
    assert flux.ajouter_a_silver(spark, premier, t, jours) == 1
    second = flux.nettoyer(lot(spark, BONNE, autre, debut=100), zones(spark), "zone")
    assert flux.ajouter_a_silver(spark, second, t, jours) == 1   # BONNE est déjà là
    assert flux.ajouter_a_silver(spark, second, t, jours) == 1   # le même lot refait après une panne : même réponse
    assert spark.read.format("delta").load(t.silver_courses).count() == 2


def test_gold_ne_compte_pas_deux_fois_un_lot_refait(spark, tmp_path, monkeypatch):
    """Gold est recalculé depuis Silver, pas additionné."""
    monkeypatch.setattr(flux, "execute_values", lambda *a, **k: None)
    monkeypatch.setattr(flux, "postgres", lambda: contextlib.nullcontext())
    t = Tables("v1", str(tmp_path))
    propres = flux.nettoyer(lot(spark, BONNE, {**BONNE, "montant": 24.5}), zones(spark), "zone")
    jours = [l.jour for l in propres.select("jour").distinct().collect()]
    for _ in range(2):
        flux.ajouter_a_silver(spark, propres, t, jours)
        flux.recalculer_gold(spark, propres, t, jours)
    demande = spark.read.format("delta").load(t.demande).collect()
    assert [(l.secteur, l.courses, l.revenu) for l in demande] == [("132", 2, 100.0)]


def test_decoupage_change_entre_v1_et_v2(spark):
    df = lot(spark, BONNE, {**BONNE, "zone_depart": 230}, {**BONNE, "zone_depart": 200})
    par = {d: {l.secteur for l in flux.nettoyer(df, zones(spark), d).collect()} for d in ("zone", "arrondissement")}
    assert par == {"zone": {"132", "230", "200"}, "arrondissement": {"Queens", "Manhattan", "Inconnu"}}


def test_pseudonyme_stable_et_sans_numero(spark, monkeypatch):
    df = spark.createDataFrame([(42,), (42,), (43,)], "chauffeur_id int")
    cles = [l.c for l in df.select(flux.pseudonyme().alias("c")).collect()]
    assert cles[0] == cles[1] != cles[2] and len(cles[0]) == 64
    monkeypatch.setenv("SEL_PSEUDONYME", "un autre sel")
    assert df.select(flux.pseudonyme().alias("c")).first().c != cles[0]


def test_version_active_ne_peut_pas_etre_effacee():
    with pytest.raises(SystemExit):
        flux.effacer_version("v1")
