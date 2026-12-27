"""Cube analytique de la demande, calculé avec Spark SQL (GROUP BY CUBE) puis publié dans PostgreSQL.

    python cube.py                 calcule le cube
    python cube.py --montrer       calcule, puis affiche trois exemples de navigation

Dimensions : mois, arrondissement, jour de la semaine, tranche horaire. Mesures : courses, revenu, panier moyen, distance, durée.
« Tous » veut dire que la dimension est regroupée. niveau = nombre de dimensions regroupées (0 = détail, 4 = total général).
"""
import argparse

from commun import Tables, creer_spark, remplacer_table

CUBE = """
SELECT CAST(bit_count(grouping_id()) AS INT) AS niveau,
       if(grouping(t.mois) = 1, 'Tous', t.mois) AS mois,
       if(grouping(z.arrondissement) = 1, 'Tous', z.arrondissement) AS arrondissement,
       if(grouping(t.jour_semaine) = 1, 'Tous', t.jour_semaine) AS jour_semaine,
       if(grouping(t.tranche) = 1, 'Tous', t.tranche) AS tranche,
       sum(d.courses) AS courses,
       round(sum(d.revenu), 2) AS revenu,
       round(sum(d.revenu) / sum(d.courses), 2) AS panier_moyen,
       -- moyenne pondérée : une moyenne de moyennes serait fausse
       round(sum(d.distance * d.courses) / sum(d.courses), 2) AS distance_moyenne,
       round(sum(d.duree * d.courses) / sum(d.courses), 1) AS duree_moyenne
FROM demande d
JOIN temps t ON t.heure = d.heure
JOIN zones z ON z.zone_id = CAST(d.secteur AS INT)
GROUP BY CUBE (t.mois, z.arrondissement, t.jour_semaine, t.tranche)
"""

EXEMPLES = {
    "Regrouper (roll-up) : revenu par arrondissement": """
        SELECT arrondissement, courses, revenu, panier_moyen FROM cube
        WHERE mois = 'Tous' AND jour_semaine = 'Tous' AND tranche = 'Tous' AND arrondissement <> 'Tous' ORDER BY courses DESC""",
    "Détailler (drill-down) : Manhattan par tranche horaire": """
        SELECT tranche, courses, panier_moyen, duree_moyenne FROM cube
        WHERE mois = 'Tous' AND jour_semaine = 'Tous' AND arrondissement = 'Manhattan' AND tranche <> 'Tous' ORDER BY tranche""",
    "Couper (slice) : le samedi, par arrondissement et tranche": """
        SELECT arrondissement, tranche, courses FROM cube
        WHERE mois = 'Tous' AND jour_semaine = 'samedi' AND tranche <> 'Tous' AND arrondissement IN ('Manhattan', 'Queens', 'Brooklyn')
        ORDER BY arrondissement, tranche""",
}


def construire(spark, t: Tables):
    for nom, chemin in {"demande": t.demande, "temps": t.dim_temps, "zones": t.dim_zone}.items():
        spark.read.format("delta").load(chemin).createOrReplaceTempView(nom)
    spark.sql(CUBE).coalesce(1).write.format("delta").mode("overwrite").save(t.cube)
    return spark.read.format("delta").load(t.cube)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--montrer", action="store_true")
    montrer = p.parse_args().montrer
    spark, tables = creer_spark("cube"), Tables()
    cube = construire(spark, tables)
    print("cellules du cube publiées :", remplacer_table(cube, "serving.cube_demande"))
    if montrer:
        cube.createOrReplaceTempView("cube")
        for titre, requete in EXEMPLES.items():
            print("\n" + titre)
            spark.sql(requete).show(30, truncate=False)
    spark.stop()
