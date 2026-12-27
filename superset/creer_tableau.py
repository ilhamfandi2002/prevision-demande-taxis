"""Crée le tableau de bord métier dans Superset. Peut être relancé : ce qui existe est mis à jour, jamais doublé."""
import json
import os

from superset.app import create_app

BLEU, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"
TITRE = "UrbanFlow : où envoyer les chauffeurs ?"

SOURCES = {
    "decision": "SELECT * FROM serving.v_decision",
    "zones_a_renforcer": """SELECT zone AS "Zone", arrondissement AS "Arrondissement", round(courses_prevues) AS "Courses prévues",
            disponibles AS "Chauffeurs sur place", chauffeurs_a_envoyer AS "À envoyer"
        FROM serving.v_decision WHERE chauffeurs_a_envoyer > 0 ORDER BY chauffeurs_a_envoyer DESC LIMIT 10""",
    "previsions_test": "SELECT heure, zone, arrondissement, reel, prevu, reference FROM serving.v_previsions WHERE usage = 'evaluation'",
    "cube_arrondissement": """SELECT arrondissement, courses, revenu, panier_moyen FROM serving.cube_demande
        WHERE mois = 'Tous' AND jour_semaine = 'Tous' AND tranche = 'Tous' AND arrondissement NOT IN ('Tous', 'Unknown', 'N/A')""",
    "cube_jour_tranche": """SELECT CASE jour_semaine WHEN 'lundi' THEN '1 lundi' WHEN 'mardi' THEN '2 mardi' WHEN 'mercredi' THEN '3 mercredi'
            WHEN 'jeudi' THEN '4 jeudi' WHEN 'vendredi' THEN '5 vendredi' WHEN 'samedi' THEN '6 samedi' ELSE '7 dimanche' END AS jour,
            split_part(tranche, ' (', 1) AS tranche, courses FROM serving.cube_demande
        WHERE mois = 'Tous' AND arrondissement = 'Tous' AND jour_semaine <> 'Tous' AND tranche <> 'Tous'""",
}


def mesure(expression: str, nom: str) -> dict:
    return {"expressionType": "SQL", "sqlExpression": expression, "label": nom, "optionName": f"metric_{nom}"}


def graphiques() -> list[dict]:
    """Largeur sur 12 colonnes, hauteur en unités de 8 pixels."""
    chiffre = {"viz": "big_number_total", "source": "decision", "largeur": 3, "hauteur": 16}
    return [
        {**chiffre, "nom": "Courses prévues, heure suivante",
         "params": {"metric": mesure("SUM(courses_prevues)", "Courses prévues"), "y_axis_format": ",.0f",
                    "subheader": "dans toute la ville"}},
        {**chiffre, "nom": "Zones en tension",
         "params": {"metric": mesure("COUNT(*) FILTER (WHERE en_tension)", "Zones"), "y_axis_format": ",d",
                    "subheader": "plus de 3 courses par chauffeur disponible"}},
        {**chiffre, "nom": "Chauffeurs à envoyer",
         "params": {"metric": mesure("SUM(chauffeurs_a_envoyer)", "Chauffeurs"), "y_axis_format": ",d",
                    "subheader": "pour revenir à 3 courses par chauffeur"}},
        {**chiffre, "nom": "Chauffeurs disponibles",
         "params": {"metric": mesure("SUM(disponibles)", "Disponibles"), "y_axis_format": ",d"}},
        {"nom": "Décision : les 10 zones à renforcer d'abord", "viz": "table", "source": "zones_a_renforcer", "largeur": 6, "hauteur": 56,
         "params": {"query_mode": "raw", "all_columns": ["Zone", "Arrondissement", "Courses prévues", "Chauffeurs sur place", "À envoyer"],
                    "order_by_cols": ['["À envoyer", false]'], "row_limit": 100, "show_cell_bars": False}},
        {"nom": "Prévision contre réalité sur la période de test (courses par heure)", "viz": "echarts_timeseries_line",
         "source": "previsions_test", "largeur": 6, "hauteur": 56,
         "params": {"x_axis": "heure", "time_grain_sqla": "PT1H", "metrics": [mesure("SUM(reel)", "Réel"), mesure("SUM(prevu)", "Prévu")],
                    "groupby": [], "show_legend": True, "rich_tooltip": True, "y_axis_format": "~s", "x_axis_time_format": "%d/%m",
                    "row_limit": 10000}},
        {"nom": "Revenu par arrondissement (cube)", "viz": "echarts_timeseries_bar", "source": "cube_arrondissement", "largeur": 6,
         "hauteur": 48,
         "params": {"x_axis": "arrondissement", "metrics": [mesure("SUM(revenu)", "Revenu ($)")], "groupby": [], "orientation": "horizontal",
                    "x_axis_sort": "Revenu ($)", "x_axis_sort_asc": True, "show_value": True, "show_legend": False, "y_axis_format": ".3~s",
                    "row_limit": 100}},
        {"nom": "Quand roule-t-on ? Courses par jour et tranche horaire (cube)", "viz": "heatmap_v2", "source": "cube_jour_tranche",
         "largeur": 6, "hauteur": 48,
         "params": {"x_axis": "tranche", "groupby": "jour", "metric": mesure("SUM(courses)", "Courses"), "sort_x_axis": "alpha_asc",
                    "sort_y_axis": "alpha_desc", "normalize_across": "heatmap", "linear_color_scheme": "schemeBlues", "left_margin": 100, "bottom_margin": 50, "show_values": True,
                    "show_legend": True, "show_percentage": False, "y_axis_format": ".3~s", "row_limit": 1000}},
    ]


def disposition(tranches: list) -> dict:
    """Range les graphiques en lignes de 12 colonnes."""
    pos = {"DASHBOARD_VERSION_KEY": "v2", "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
           "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
           "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": TITRE}}}
    reste, ligne = 0, None
    for i, (graphique, tranche) in enumerate(tranches):
        if graphique["largeur"] > reste:
            ligne, reste = f"ROW-{i}", 12
            pos[ligne] = {"type": "ROW", "id": ligne, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                          "meta": {"background": "BACKGROUND_TRANSPARENT"}}
            pos["GRID_ID"]["children"].append(ligne)
        reste -= graphique["largeur"]
        cle = f"CHART-{i}"
        pos[ligne]["children"].append(cle)
        pos[cle] = {"type": "CHART", "id": cle, "children": [], "parents": ["ROOT_ID", "GRID_ID", ligne],
                    "meta": {"chartId": tranche.id, "uuid": str(tranche.uuid), "sliceName": tranche.slice_name,
                             "width": graphique["largeur"], "height": graphique["hauteur"]}}
    return pos


def main() -> None:
    from superset import db
    from superset.connectors.sqla.models import SqlaTable
    from superset.models.core import Database
    from superset.models.dashboard import Dashboard
    from superset.models.slice import Slice

    def trouver(classe, **cle):
        objet = db.session.query(classe).filter_by(**cle).one_or_none()
        if objet is None:
            objet = classe(**cle)
            db.session.add(objet)
        return objet

    base = trouver(Database, database_name="UrbanFlow (lecture seule)")
    base.set_sqlalchemy_uri(f"postgresql+psycopg2://lecteur:{os.environ['LECTEUR_PASSWORD']}@postgres:5432/urbanflow")
    db.session.flush()
    tables = {}
    for nom, sql in SOURCES.items():
        table = trouver(SqlaTable, table_name=nom, database_id=base.id)
        table.database, table.schema, table.sql = base, "serving", sql
        db.session.flush()
        table.fetch_metadata()
        tables[nom] = table

    tranches = []
    for g in graphiques():
        tranche = trouver(Slice, slice_name=g["nom"])
        table = tables[g["source"]]
        tranche.viz_type, tranche.datasource_type, tranche.datasource_id = g["viz"], "table", table.id
        taille = {"header_font_size": 0.4, "subheader_font_size": 0.125} if g["viz"] == "big_number_total" else {}
        tranche.params = json.dumps({"viz_type": g["viz"], **taille, "datasource": f"{table.id}__table", "adhoc_filters": [], **g["params"]})
        db.session.flush()
        tranches.append((g, tranche))

    tableau = trouver(Dashboard, slug="urbanflow")
    tableau.dashboard_title, tableau.published = TITRE, True
    tableau.slices = [t for _, t in tranches]
    tableau.position_json = json.dumps(disposition(tranches))
    tableau.json_metadata = json.dumps({"label_colors": {"Réel": BLEU, "Prévu": ORANGE, "Revenu ($)": BLEU}, "refresh_frequency": 60,
                                        "cross_filters_enabled": False})
    db.session.commit()
    print("Tableau de bord prêt : http://localhost:8088/superset/dashboard/urbanflow/")


if __name__ == "__main__":
    app = create_app()
    with app.app_context():
        main()
