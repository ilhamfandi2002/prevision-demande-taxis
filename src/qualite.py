"""Contrôle qualité à l'entrée de Silver, avec Great Expectations.

Les règles sont dans regles/courses.json. Le même fichier sert deux fois :
- Great Expectations juge le lot : OK, ou KO si une règle bloquante dépasse sa tolérance (« mostly »). En temps réel, un lot
  peut contenir 3 courses : une seule erreur ferait 33 %. Il faut donc aussi au moins DEFAUTS_MINIMUM lignes en défaut ;
- raisons() marque chaque course qui ne respecte pas une règle bloquante : elle part en quarantaine, même dans un lot OK.
"""
import json
import os
from pathlib import Path

os.environ.setdefault("GX_ANALYTICS_ENABLED", "false")   # aucune statistique envoyée à l'extérieur

import great_expectations as gx  # noqa: E402
from pyspark.sql import Column, DataFrame  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

REGLES = Path(__file__).resolve().parent.parent / "regles/courses.json"
DEFAUTS_MINIMUM = 10


def charger_regles(chemin: Path = REGLES) -> list[dict]:
    return json.loads(chemin.read_text(encoding="utf-8"))


def _classe_gx(nom: str):
    """expect_column_values_to_not_be_null -> gx.expectations.ExpectColumnValuesToNotBeNull"""
    return getattr(gx.expectations, "".join(mot.capitalize() for mot in nom.split("_")))


def controler(df: DataFrame, regles: list[dict]) -> dict:
    """Verdict de Great Expectations sur un lot : statut, et détail par règle."""
    contexte = gx.get_context(mode="ephemeral")
    contexte.variables.progress_bars = {"globally": False}
    lot = (contexte.data_sources.add_spark("silver").add_dataframe_asset("lot")
           .add_batch_definition_whole_dataframe("tout").get_batch({"dataframe": df}))
    suite = gx.ExpectationSuite(name="courses", expectations=[
        _classe_gx(r["regle"])(**r["parametres"], meta={"id": r["id"]}) for r in regles])
    par_id = {}
    for resultat in lot.validate(suite, result_format={"result_format": "BASIC", "partial_unexpected_count": 0}).results:
        identifiant = resultat.expectation_config.meta["id"]
        if _en_erreur(resultat.exception_info):   # panne du contrôle, pas un défaut des données
            raise RuntimeError(f"règle {identifiant} : {resultat.exception_info}")
        par_id[identifiant] = {"succes": bool(resultat.success), "defauts": int(resultat.result.get("unexpected_count") or 0)}
    details = [{**{k: r[k] for k in ("id", "dimension", "severite")}, **par_id[r["id"]]} for r in regles]
    # Une règle sur le lot entier (lot vide) n'a pas de nombre de lignes : elle compte toujours.
    lot_entier = {r["id"] for r in regles if r["regle"].startswith("expect_table_")}
    ko = any(not d["succes"] and d["severite"] == "bloquant" and (d["id"] in lot_entier or d["defauts"] >= DEFAUTS_MINIMUM)
             for d in details)
    return {"statut": "KO" if ko else "OK", "regles": details}


def _en_erreur(info: dict | None) -> bool:
    return bool(info) and (info.get("raised_exception") is True
                           or any(isinstance(v, dict) and v.get("raised_exception") for v in info.values()))


def _defaut(regle: dict) -> Column | None:
    """Condition Spark « cette ligne ne respecte pas la règle » ; None si la règle porte sur le lot entier."""
    nom, p = regle["regle"], regle["parametres"]
    if nom == "expect_column_values_to_not_be_null":
        return F.col(p["column"]).isNull()
    if nom == "expect_column_values_to_be_in_set":
        return ~F.col(p["column"]).isin(p["value_set"])
    if nom == "expect_column_values_to_be_between":
        col, conditions = F.col(p["column"]), []
        if "min_value" in p:
            conditions.append(col <= p["min_value"] if p.get("strict_min") else col < p["min_value"])
        if "max_value" in p:
            conditions.append(col >= p["max_value"] if p.get("strict_max") else col > p["max_value"])
        return conditions[0] if len(conditions) == 1 else conditions[0] | conditions[1]
    if nom == "expect_column_pair_values_a_to_be_greater_than_b":
        a, b = F.col(p["column_A"]), F.col(p["column_B"])
        return a < b if p.get("or_equal") else a <= b
    if nom == "expect_column_pair_values_to_be_equal":
        return F.col(p["column_A"]) != F.col(p["column_B"])
    if nom.startswith("expect_table_"):
        return None
    raise ValueError(f"règle {regle['id']} : {nom} n'est pas prévue pour le tri ligne par ligne")


def raisons(regles: list[dict]) -> Column:
    """Liste des règles bloquantes non respectées par la ligne ; vide si la ligne est bonne.

    Une valeur manquante ne compte que pour la règle « remplie », comme dans Great Expectations.
    """
    tests = [F.when(defaut, F.lit(r["id"])) for r in regles
             if r["severite"] == "bloquant" and (defaut := _defaut(r)) is not None]
    return F.array_compact(F.array(*tests))
