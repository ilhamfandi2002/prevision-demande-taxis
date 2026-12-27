"""Variables du modèle, coupure dans le temps, cube et cohérence du catalogue."""
import json
from datetime import datetime, timedelta

import pytest
from pyspark.sql import functions as F

import modele
from commun import RACINE, Tables
from cube import construire

DEBUT = datetime(2024, 1, 1)


@pytest.fixture(scope="module")
def variables(spark):
    """Deux zones sur 200 heures. Zone 1 : la valeur est le numéro de l'heure. Zone 2 : aucune course."""
    heures = [DEBUT + timedelta(hours=i) for i in range(201)]
    demande = spark.createDataFrame([("1", h, i) for i, h in enumerate(heures[:201])], "secteur string, heure timestamp, courses long")
    zones = spark.createDataFrame([(1,), (2,), (264,)], "zone_id int")
    temps = spark.createDataFrame([(h, h.hour, h.isoweekday(), h.weekday() > 4, False) for h in heures],
                                  "heure timestamp, heure_jour int, num_jour int, week_end boolean, ferie boolean")
    meteo = spark.createDataFrame([(h, float(i), 0.0, 1.0) for i, h in enumerate(heures)],
                                  "heure timestamp, temperature_c double, pluie_mm double, vent_ms double")
    fin = heures[199]   # l'heure 200 est en cours : 200 courses déjà arrivées, à ne pas utiliser
    return modele.construire_variables(demande, zones, temps, meteo, fin).persist()


def test_variables_regardent_seulement_le_passe(variables):
    l = variables.where((F.col("zone_id") == 1) & (F.col("heure") == DEBUT + timedelta(hours=180))).first()
    assert (l.courses, l.il_y_a_1h, l.il_y_a_24h, l.il_y_a_1_semaine) == (180, 179, 156, 12)
    assert (l.hausse_veille, l.hausse_semaine) == (1, 1)
    assert l.estimation == 180
    assert l.moyenne_24h == pytest.approx(sum(range(156, 180)) / 24)
    assert l.temperature_c == 179   # la météo de l'heure d'avant


def test_heure_a_prevoir_sans_cible(variables):
    futur = variables.where("courses IS NULL").collect()
    assert {(l.zone_id, l.heure) for l in futur} == {(z, DEBUT + timedelta(hours=200)) for z in (1, 2)}
    assert {l.il_y_a_1h for l in futur} == {199, 0}


def test_zone_sans_course_vaut_zero_et_zone_inconnue_exclue(variables):
    assert variables.where("zone_id = 2 AND courses = 0").count() == 200 - 169
    assert variables.where("zone_id = 264").count() == 0


def test_coupure_dans_le_temps(spark):
    df = spark.createDataFrame([(DEBUT + timedelta(hours=i),) for i in range(400)], "heure timestamp")
    parties = modele.couper(df)[:3]
    bornes = [p.agg(F.min("heure"), F.max("heure"), F.count("*")).first() for p in parties]
    assert [b[2] for b in bornes] == [280, 60, 60]
    assert bornes[0][1] < bornes[1][0] and bornes[1][1] < bornes[2][0]


def test_cube_totaux_et_moyenne_ponderee(spark, tmp_path):
    t = Tables("v1", str(tmp_path))
    spark.createDataFrame([("1", DEBUT, 1, 10.0, 2.0, 5.0), ("2", DEBUT, 3, 90.0, 6.0, 9.0)],
                          "secteur string, heure timestamp, courses long, revenu double, distance double, duree double"
                          ).write.format("delta").save(t.demande)
    spark.createDataFrame([(DEBUT, "2024-01", "lundi", "nuit")], "heure timestamp, mois string, jour_semaine string, tranche string"
                          ).write.format("delta").save(t.dim_temps)
    spark.createDataFrame([(1, "Queens"), (2, "Bronx")], "zone_id int, arrondissement string").write.format("delta").save(t.dim_zone)
    cube = construire(spark, t)
    assert cube.count() == 8 * 3   # 2^3 regroupements x (2 arrondissements + Tous)
    total = cube.where("niveau = 4").collect()
    assert len(total) == 1
    assert (total[0].courses, total[0].panier_moyen, total[0].distance_moyenne) == (4, 25.0, 5.0)


def test_catalogue_coherent():
    c = json.loads((RACINE / "config/catalogue.json").read_text(encoding="utf-8"))
    for nom, t in c["traitements"].items():
        assert set(t["entrees"] + t["sorties"]) <= set(c["tables"]), nom
    for nom, fiche in c["tables"].items():
        assert "table" not in fiche or hasattr(Tables(), fiche["table"]), nom
