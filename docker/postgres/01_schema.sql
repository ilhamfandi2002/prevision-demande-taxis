-- ops : base de l'application de taxis (source, lue par Debezium)
-- serving : résultats de la couche Gold pour les tableaux de bord
-- suivi : état de la chaîne (lots, qualité, modèles) pour Grafana
CREATE SCHEMA ops;
CREATE SCHEMA serving;
CREATE SCHEMA suivi;

-- nom et telephone identifient directement une personne : Debezium ne les lit pas.
CREATE TABLE ops.chauffeurs (
    chauffeur_id integer PRIMARY KEY,
    nom          text        NOT NULL,
    telephone    text        NOT NULL,
    statut       text        NOT NULL CHECK (statut IN ('disponible', 'occupe', 'hors_ligne')),
    zone_id      integer     NOT NULL CHECK (zone_id BETWEEN 1 AND 265),
    modifie_le   timestamptz NOT NULL DEFAULT now()
);
-- Chauffeurs fictifs
INSERT INTO ops.chauffeurs (chauffeur_id, nom, telephone, statut, zone_id)
SELECT g, 'Chauffeur ' || g, '+1555' || lpad(g::text, 7, '0'),
       (ARRAY['disponible', 'disponible', 'occupe', 'hors_ligne'])[1 + floor(random() * 4)::int],
       1 + floor(random() * 263)::int
FROM generate_series(1, 3000) g;
CREATE PUBLICATION decisionnel FOR TABLE ops.chauffeurs;

CREATE TABLE serving.zones (
    zone_id        integer PRIMARY KEY,
    zone           text,
    arrondissement text
);
-- « version » : une par logique de calcul. Deux versions coexistent pendant un rejeu Kappa.
CREATE TABLE serving.demande_horaire (
    version     text      NOT NULL,
    secteur     text      NOT NULL,
    heure       timestamp NOT NULL,
    courses     bigint    NOT NULL,
    revenu      double precision,
    distance    double precision,
    duree       double precision,
    maj_le      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (version, secteur, heure)
);
CREATE TABLE serving.chauffeurs (
    cle_chauffeur text PRIMARY KEY,
    statut        text    NOT NULL,
    zone_id       integer NOT NULL,
    modifie_le    timestamptz,
    maj_le        timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE serving.cube_demande (
    niveau         integer NOT NULL,   -- nombre de dimensions regroupées : 0 = détail complet, 4 = total général
    mois           text,
    arrondissement text,
    jour_semaine   text,
    tranche        text,
    courses        bigint,
    revenu         double precision,
    panier_moyen   double precision,
    distance_moyenne double precision,
    duree_moyenne  double precision
);
CREATE TABLE serving.previsions (
    usage     text      NOT NULL,      -- 'evaluation' (heures connues) ou 'prochaine_heure'
    zone_id   integer   NOT NULL,
    heure     timestamp NOT NULL,
    prevu     double precision NOT NULL,
    reference double precision,        -- même heure, une semaine avant
    reel      double precision,
    modele    text NOT NULL,
    PRIMARY KEY (usage, zone_id, heure)
);
CREATE TABLE suivi.lots (
    version         text   NOT NULL,
    lot             bigint NOT NULL,
    termine_le      timestamptz NOT NULL DEFAULT now(),
    mode            text   NOT NULL,
    recus           bigint NOT NULL,
    acceptes        bigint NOT NULL,
    doublons        bigint NOT NULL,
    quarantaine     bigint NOT NULL,
    statut          text   NOT NULL CHECK (statut IN ('OK', 'KO')),
    duree_s         double precision NOT NULL,
    latence_s       double precision,   -- âge du plus récent message Kafka du lot quand le résultat est prêt
    dernier_depart  timestamp,
    PRIMARY KEY (version, lot)
);
CREATE TABLE suivi.regles (
    version    text   NOT NULL,
    lot        bigint NOT NULL,
    regle      text   NOT NULL,
    dimension  text   NOT NULL,
    severite   text   NOT NULL,
    succes     boolean NOT NULL,
    defauts    bigint NOT NULL,
    PRIMARY KEY (version, lot, regle)
);
CREATE TABLE suivi.modeles (
    entraine_le timestamptz NOT NULL DEFAULT now(),
    run_id      text PRIMARY KEY,
    modele      text NOT NULL,
    mae         double precision,
    rmse        double precision,
    r2          double precision,
    mae_reference double precision,
    promu       boolean NOT NULL
);

CREATE VIEW serving.v_offre AS
SELECT zone_id, count(*) AS disponibles FROM serving.chauffeurs WHERE statut = 'disponible' GROUP BY zone_id;

-- Demande de la dernière heure connue face aux chauffeurs disponibles
CREATE VIEW serving.v_tension AS
WITH demande AS (
    SELECT secteur::int AS zone_id, courses, heure FROM serving.demande_horaire
    WHERE version = 'v1' AND heure = (SELECT max(heure) FROM serving.demande_horaire WHERE version = 'v1')
)
SELECT z.zone_id, z.zone, z.arrondissement, d.heure, d.courses, coalesce(o.disponibles, 0) AS disponibles,
       d.courses::numeric / greatest(coalesce(o.disponibles, 0), 1) AS courses_par_chauffeur,
       d.courses::numeric / greatest(coalesce(o.disponibles, 0), 1) > 3 AS en_tension
FROM demande d JOIN serving.zones z USING (zone_id) LEFT JOIN serving.v_offre o USING (zone_id);

-- La décision : où envoyer des chauffeurs pour l'heure qui vient
CREATE VIEW serving.v_decision AS
SELECT z.zone_id, z.zone, z.arrondissement, p.heure, round(p.prevu::numeric, 1) AS courses_prevues,
       coalesce(o.disponibles, 0) AS disponibles,
       round(p.prevu::numeric / greatest(coalesce(o.disponibles, 0), 1), 2) AS courses_par_chauffeur,
       p.prevu / greatest(coalesce(o.disponibles, 0), 1) > 3 AS en_tension,
       greatest(ceil(p.prevu / 3)::int - coalesce(o.disponibles, 0)::int, 0) AS chauffeurs_a_envoyer
FROM serving.previsions p
JOIN serving.zones z USING (zone_id)
LEFT JOIN serving.v_offre o USING (zone_id)
WHERE p.usage = 'prochaine_heure';

CREATE VIEW serving.v_demande AS
SELECT d.heure, d.secteur::int AS zone_id, z.zone, z.arrondissement, d.courses, d.revenu
FROM serving.demande_horaire d JOIN serving.zones z ON z.zone_id = d.secteur::int WHERE d.version = 'v1';

CREATE VIEW serving.v_previsions AS
SELECT p.*, z.zone, z.arrondissement FROM serving.previsions p JOIN serving.zones z USING (zone_id);
