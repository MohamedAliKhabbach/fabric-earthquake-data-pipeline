# Pipeline de données sismiques sur Microsoft Fabric

Pipeline de données automatisé qui récupère chaque jour les séismes publiés par l'API USGS, les traite selon l'**architecture Médaillon (Bronze / Silver / Gold)** dans un Lakehouse Microsoft Fabric, puis les expose dans un tableau de bord Power BI.

![Architecture](docs/01-architecture.png)

> **Note :** ce projet a été réalisé en suivant un tutoriel vidéo (Microsoft Fabric : Earthquake Data Pipeline). Les modifications et améliorations que j'ai faites sont indiquées dans la section [Ce que j'ai ajouté](#ce-que-jai-ajouté).

---

## Sommaire

1. [Contexte et objectifs](#contexte-et-objectifs)
2. [Architecture](#architecture)
3. [Technologies](#technologies)
4. [Structure du dépôt](#structure-du-dépôt)
5. [Détail des couches](#détail-des-couches)
6. [Orchestration avec Data Factory](#orchestration-avec-data-factory)
7. [Tableau de bord Power BI](#tableau-de-bord-power-bi)
8. [Reproduire le projet](#reproduire-le-projet)
9. [Limites et améliorations](#limites-et-améliorations)
10. [Ce que j'ai appris](#ce-que-jai-appris)
11. [Auteur](#auteur)

---

## Contexte et objectifs

Les données sismiques aident les institutions, les chercheurs et les assureurs à évaluer les risques. L'objectif est de mettre en place un flux **entièrement automatisé** qui :

- collecte chaque jour les séismes depuis l'API publique de l'USGS ;
- conserve les données brutes pour la traçabilité ;
- nettoie et structure les données ;
- enrichit chaque séisme (code pays, classe de gravité) ;
- met le résultat à disposition d'un tableau de bord.

## Architecture

```
API USGS (GeoJSON)
      │
      ▼
Bronze : fichiers JSON bruts (Lakehouse, dossier Files/)
      │   PySpark
      ▼
Silver : table Delta  earthquake_events_silver
      │   PySpark + reverse_geocoder
      ▼
Gold : table Delta  earthquake_events_gold
      │
      ▼
Power BI (Direct Lake)

Orchestration : Data Factory (Bronze → Silver → Gold, planification quotidienne)
```

## Technologies

| Besoin | Outil |
|---|---|
| Plateforme | Microsoft Fabric |
| Stockage | Lakehouse, OneLake, format Delta |
| Traitement | PySpark, Python (`requests`, `reverse_geocoder`) |
| Orchestration | Data Factory (pipeline) |
| Visualisation | Power BI |
| Source | API USGS Earthquake (GeoJSON) |
| Versionnement | Git / GitHub |

## Structure du dépôt

```
├── README.md
├── notebooks/
│   ├── 01_bronze_ingestion.ipynb
│   ├── 02_silver_transformation.ipynb
│   └── 03_gold_enrichment.ipynb
└── docs/
    ├── 01-architecture.png
    ├── 02-workspace-lakehouse.png
    ├── 03-bronze-json.png
    ├── 04-silver-table.png
    ├── 05-gold-table.png
    ├── 06-pipeline.png
    ├── 07-run-history.png
    ├── 08-dashboard.png
    └── 09-dashboard-map.png
```

## Détail des couches

### Environnement

Un workspace Fabric et un Lakehouse contiennent les fichiers (Bronze) et les tables Delta (Silver et Gold).

![Workspace et Lakehouse](docs/02-workspace-lakehouse.png)

### Bronze : ingestion brute

- **Rôle :** stocker les données telles que reçues, pour pouvoir auditer ou rejouer le traitement.
- **Source :** `https://earthquake.usgs.gov/fdsnws/event/1/query?format=geojson&starttime=...&endtime=...`
- **Entrées :** `start_date` et `end_date`, fournies par le pipeline.
- **Sortie :** un fichier `Files/<start_date>_earthquake_data.json`.

![Fichier JSON Bronze](docs/03-bronze-json.png)

### Silver : nettoyage et structuration

- Lecture du JSON (`multiline=true`).
- Aplatissement du GeoJSON : `id`, `longitude`, `latitude`, `elevation`, `title`, `place_description`, `sig`, `mag`, `magType`, `time`, `updated`.
- Conversion des horodatages (millisecondes) en `TimestampType`.
- Écriture dans la table Delta `earthquake_events_silver`.

![Table Silver](docs/04-silver-table.png)

### Gold : enrichissement

- Ajout de `country_code` par géocodage inverse (`reverse_geocoder`).
- Ajout de `sig_class` selon la colonne `sig` :

| Condition | `sig_class` |
|---|---|
| `sig` < 100 | Low |
| 100 ≤ `sig` < 500 | Moderate |
| `sig` ≥ 500 | High |

- Écriture dans la table Delta `earthquake_events_gold`.

![Table Gold](docs/05-gold-table.png)

## Orchestration avec Data Factory

Un pipeline enchaîne trois notebooks : **Bronze → Silver → Gold**. Chaque activité ne démarre que si la précédente a réussi, et le pipeline est planifié une fois par jour.

![Pipeline Data Factory](docs/06-pipeline.png)

![Historique d'exécution](docs/07-run-history.png)

## Tableau de bord Power BI

Le rapport lit la table Gold. Indicateurs affichés : *(à compléter selon ton rapport, par exemple nombre de séismes, répartition par pays, répartition par classe de gravité, carte)*.

![Tableau de bord](docs/08-dashboard.png)

![Carte des séismes](docs/09-dashboard-map.png)

## Reproduire le projet

**Prérequis :** un compte Microsoft Fabric avec une capacité (essai possible).

1. Créer un workspace et un Lakehouse.
2. Créer un environnement Fabric avec la bibliothèque publique `reverse_geocoder`, puis le publier.
3. Importer les trois notebooks du dossier `notebooks/` et les attacher au Lakehouse.
4. Créer un pipeline Data Factory avec trois activités Notebook reliées par « On success », en passant `start_date` et `end_date` en paramètres.
5. Lancer le pipeline, puis le planifier.
6. Créer un rapport Power BI sur la table `earthquake_events_gold`.

## Limites et améliorations

- **Doublons :** Silver et Gold utilisent `mode("append")`. Relancer le pipeline sur la même période peut dupliquer des lignes. Amélioration prévue : `MERGE` (upsert) sur la colonne `id`.
- **Qualité des données :** il n'y a pas encore de contrôles automatiques (valeurs nulles, plages de magnitude, doublons).
- **Gestion d'erreurs :** ajouter `raise_for_status()` et des logs dans le notebook Bronze.
- **Géocodage :** l'UDF Python traite les lignes une par une, ce qui devient lent sur de gros volumes.
- **CI/CD :** pas d'intégration Git native Fabric ni de déploiement automatisé pour l'instant.

## Ce que j'ai ajouté

*(Remplis uniquement ce que tu as réellement fait, par exemple : MERGE sur `id`, vérification des doublons, `raise_for_status`, tests de qualité. Si tu n'as rien modifié, supprime cette section.)*

- …

## Ce que j'ai appris

- Concevoir une architecture Médaillon dans un Lakehouse.
- Écrire des transformations PySpark et des tables Delta.
- Orchestrer des notebooks avec Data Factory et des paramètres dynamiques.
- Penser à la reprise sur erreur et à l'idempotence d'un pipeline.

## Auteur

**Mohamed Ali Khabbach**, étudiant ingénieur en Génie Informatique (IGA Casablanca), à la recherche d'un PFE en Data Engineering.

- LinkedIn : https://www.linkedin.com/in/mohamedali-khabbach
- GitHub : https://github.com/MohamedAliKhabbach