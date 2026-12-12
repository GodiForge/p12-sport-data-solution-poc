# POC « Avantages Sportifs » — Sport Data Solution

**Projet P12 — Gérez un projet d'infrastructure**  
**Entreprise :** Sport Data Solution (Lattes, Hérault — 161 salariés)

---

## 1. Présentation du projet et objectifs métier

Ce dépôt contient l'infrastructure complète et reproductible du Proof of Concept (POC) **« Avantages Sportifs »** conçu pour l'entreprise **Sport Data Solution**. L'objectif est d'automatiser la collecte des activités physiques des salariés, de vérifier leur éligibilité aux avantages sociaux et de fournir des indicateurs fiables à la direction et aux ressources humaines.

### Règles métier implémentées
* **Prime « Mobilité Douce » (5 % du salaire brut annuel, simulable jusqu'à 8 % dans Airflow) :** attribuée aux salariés déclarant venir travailler à pied, en course à pied ($\le 15\text{ km}$), à vélo, en trottinette ou assimilé ($\le 25\text{ km}$). Les distances réelles sont calculées depuis le domicile jusqu'au siège de Lattes via **Google Maps Routes API** (avec cache local persistant `gmaps_cache.json` et repli géographique par code postal).
* **Jours « Bien-Être » (5 jours supplémentaires par an) :** attribués aux salariés ayant enregistré au moins **15 activités sportives** sur les 12 derniers mois glissants.
* **Animation interne et gouvernance :** félicitations automatiques publiées sur **Slack** (`#avantages-sportifs`) à chaque nouvelle séance valide, et alertes immédiates sur `#alertes-pipeline` en cas de donnée aberrante ou d'incident technique.

---

## 2. Architecture technique (8 conteneurs Docker · Médaillon Bronze / Silver / Gold)

L'infrastructure repose sur une architecture **médaillon** (**Bronze** $\rightarrow$ **Silver** $\rightarrow$ **Gold**) 100 % pilotée par événements, sans aucune boucle de scrutation (*polling*). Pour une lecture immédiate sur GitHub sans zoomer, l'architecture est présentée ci-dessous en **vue globale**, puis détaillée **couche par couche**.

### Vue d'ensemble du flux de données

```mermaid
flowchart LR
    IN["📥 1 · Sources<br/>Excel RH/Sport · MinIO · FastAPI"]
    BR["🥉 2 · BRONZE<br/>Zone brute S3, Kafka, PostgreSQL & Debezium"]
    SI["🥈 3 · SILVER<br/>Google Maps API & Vues dbt Staging"]
    GO["🥇 4 · GOLD<br/>Tables dbt Marts, 3 DAGs Airflow, Power BI & Slack"]

    IN ==> BR ==> SI ==> GO

    classDef inStyle fill:#eff6ff,stroke:#2563eb,stroke-width:2px,color:#1e3a8a;
    classDef brStyle fill:#fdf3e7,stroke:#d97706,stroke-width:2px,color:#78350f;
    classDef siStyle fill:#f1f5f9,stroke:#475569,stroke-width:2px,color:#1e293b;
    classDef goStyle fill:#fefce8,stroke:#ca8a04,stroke-width:2px,color:#713f12;

    class IN inStyle;
    class BR brStyle;
    class SI siStyle;
    class GO goStyle;
```

---

### 🥉 Étape 1 — Couche BRONZE (Ingestion temps réel, Streaming & Stockage brut)

La couche **Bronze** réceptionne les données brutes, filtre les anomalies dès l'entrée et assure leur transport événementiel vers la base relationnelle.

```mermaid
flowchart TD
    subgraph ENTREES["Sources d'entrée"]
        direction LR
        E1["📄 Excel RH & Sport<br/>(161 salariés · UPSERT 02h)"]
        E2["📂 Fichiers MinIO<br/>(.json / .csv / .log)"]
        E3["🌐 FastAPI (:8000)<br/>Webhook Strava V2"]
    end

    MINIO["🪣 MinIO S3 (:9000)<br/>Bucket strava-incoming"]
    KAFKA["📨 Apache Kafka (:9092)<br/>Topics S3 & CDC"]
    WORKER["⚙️ Worker Python<br/>(sds_python_consumer)"]
    PG["🗄️ PostgreSQL 16 (:5432)<br/>Schémas raw_hr & sport_tracking"]
    DBZ["🔄 Debezium CDC (:8083)<br/>Lecture WAL logique"]
    ERR["🚨 Quarantaine rejected/<br/>+ Alerte Slack #alertes-pipeline"]

    E1 -->|"Script 01 (UPSERT)"| PG
    E2 --> MINIO
    E3 -->|"Valide (200)"| MINIO
    E3 -.->|"Rejet Pydantic (422)"| ERR

    MINIO -->|"Event S3 natif"| KAFKA
    KAFKA --> WORKER
    WORKER -->|"Données valides (is_live=TRUE) + processed/"| PG
    WORKER -.->|"Fichier invalide"| ERR
    PG -->|"WAL"| DBZ --> KAFKA

    classDef bronze fill:#fdf3e7,stroke:#d97706,stroke-width:2px,color:#1f2937;
    classDef alert fill:#fef2f2,stroke:#dc2626,stroke-width:2px,color:#7f1d1d;
    class MINIO,KAFKA,WORKER,PG,DBZ bronze;
    class ERR alert;
```

---

### 🥈 Étape 2 — Couche SILVER (Nettoyage, Enrichissement & Standardisation)

La couche **Silver** fiabilise les données brutes : elle calcule les distances routières réelles (avec cache local `gmaps_cache.json`) et standardise les unités de mesure via des vues SQL `dbt`.

```mermaid
flowchart LR
    PG_B["🗄️ PostgreSQL Bronze<br/>raw_hr.employees<br/>sport_tracking.sport_activities"]
    GMAPS["🗺️ Google Maps Routes API<br/>Distance domicile ↔ Lattes<br/>Cache local & règles 15 / 25 km"]
    STG["📐 dbt Staging (Vues Silver)<br/>stg_employees & stg_activities<br/>(mètres → km, durées min, YYYY-MM)"]

    PG_B --> GMAPS --> STG

    classDef silver fill:#f1f5f9,stroke:#64748b,stroke-width:2px,color:#1f2937;
    class GMAPS,STG silver;
```

---

### 🥇 Étape 3 — Couche GOLD (Modélisation décisionnelle, Orchestration & Restitution)

La couche **Gold** produit les tables finales prêtes pour l'analyse, vérifie leur qualité par **8 tests bloquants** et alimente les outils métiers en temps réel ou en batch quotidien.

```mermaid
flowchart TD
    STG_IN["📐 Vues Silver (stg_employees & stg_activities)"]
    MART["🏆 dbt Marts — Schéma analytics_dm<br/>dm_employee_benefits · dm_monthly_kpis · dm_commute_anomalies"]
    TEST["✅ dbt Test (8 contrôles qualité)<br/>Unicité, non-nullité, dates et distances"]
    AIRFLOW["⏱️ Apache Airflow (:8080) — 3 DAGs<br/>sport_data_pipeline (00h) · hr_daily_sync (02h) · minio_archive_cleanup"]

    subgraph RESTIT["Restitution & Animation"]
        direction LR
        PBI["📊 Power BI Desktop<br/>Tableau de bord 3 pages"]
        SLACK["💬 Slack #avantages-sportifs<br/>Félicitations temps réel"]
    end

    STG_IN --> MART --> TEST
    AIRFLOW -->|"Orchestration & Simulation"| MART
    TEST --> PBI
    TEST --> SLACK

    classDef gold fill:#fefce8,stroke:#ca8a04,stroke-width:2px,color:#1f2937;
    class MART,TEST,AIRFLOW,PBI,SLACK gold;
```

---

### Rôle détaillé des 8 conteneurs Docker

| # | Nom du conteneur | Technologie / Image | Couche | Rôle exact dans l'infrastructure |
| :--- | :--- | :--- | :--- | :--- |
| **1** | `sds_postgres` | `postgres:16-alpine` | Bronze / Gold | Héberge la base métier `sport_data_db` (`raw_hr`, `sport_tracking`, `analytics_dm`) avec journalisation logique (`wal_level=logical`) ainsi que la base interne d'Airflow. |
| **2** | `sds_kafka` | `apache/kafka:3.9.1` | Bronze | Broker de messages en mode KRaft (`:9092`) transportant les événements S3 (`sds.minio.events`) et les changements de base de données (`sds.sport_tracking.sport_activities`). |
| **3** | `sds_minio` | `pgsty/silo` (S3) | Bronze | Stockage objet compatible S3 (`:9000` API, `:9001` console web) recevant les fichiers bruts dans le bucket `strava-incoming` et émettant nativement des notifications vers Kafka. |
| **4** | `sds_debezium` | `quay.io/debezium/connect:2.6` | Bronze | Connecteur Change Data Capture (`:8083`) lisant le journal WAL de PostgreSQL pour publier en temps réel chaque nouvelle activité sportive (`is_live = TRUE`) dans Kafka. |
| **5** | `sds_dbt` | `ghcr.io/dbt-labs/dbt-postgres:1.8.2` | Silver / Gold | Exécute les transformations SQL (`dbt run` dans `/dbt_project`) et les **8 tests de qualité** (`dbt test`) pour alimenter le datamart `analytics_dm`. |
| **6** | `sds_python_consumer` | `sds_worker:latest` (Python 3.12) | Bronze / Gold | Worker événementiel unique : lit les fichiers déposés dans MinIO, contrôle leur cohérence, insère en base (`processed/`) ou met en quarantaine (`rejected/`), publie sur Slack, relance `dbt` et exécute l'UPSERT RH (`./data` et `./src` montés). |
| **7** | `sds_airflow` | `apache/airflow:2.9.3-python3.12` | Gold | Orchestrateur (`:8080`) gérant **3 DAGs** : `sport_data_pipeline` (`@daily` à minuit, simulation $5\,\% \rightarrow 8\,\%$ et reset), `hr_daily_sync` (`02h00`, synchronisation RH UPSERT) et `minio_archive_cleanup` (purge MinIO). |
| **8** | `sds_fastapi` | `sds_worker:latest` (FastAPI) | Bronze | Porte d'entrée HTTP (`:8000`) préparée pour le Webhook Strava : contrôle les types avec **Pydantic** et vérifie l'existence du salarié et du sport dans **PostgreSQL** avant dépôt dans MinIO. |

---

## 3. Arborescence du projet

```text
p12-sport-data-solution-poc/
├── .env.example                          # Modèle des variables d'environnement (sans secret)
├── .gitignore                            # Exclut .env, .venv/, logs et fichiers Excel RH nominatifs
├── requirements.txt                      # Dépendances Python locales et conteneurs workers
├── docker-compose.yml                    # Définition et orchestration des 8 conteneurs Docker
├── config/
│   └── business_rules.yaml               # Seuils métier (15 km / 25 km, prime 5 %, 5 jours bien-être)
├── docker/
│   ├── Dockerfile.worker                 # Image Python partagée par sds_python_consumer et sds_fastapi
│   └── init_db.sh                        # Création des schémas, tables, REPLICA IDENTITY et publication CDC
├── data/
│   ├── raw/                              # À alimenter manuellement avec les 2 fichiers Excel sources RH & Sport
│   ├── samples/                          # Jeu d'échantillons prêt pour les tests d'ingestion
│   │   ├── 1_course_juliette_strava.json # Activité unitaire valide (JSON)
│   │   ├── 2_lot_strava_equipe.csv       # Lot multi-salariés valide (CSV)
│   │   ├── 3_flux_applicatif.log         # Flux applicatif valide (LOG)
│   │   └── 4_course_en_erreur.json       # Activité invalide (distance et durée négatives)
│   └── processed/                        # Cache Google Maps (gmaps_cache.json), export CSV et rapport E2E
├── src/
│   ├── config.py                         # Chargement centralisé du .env et des règles métier YAML
│   ├── 01_ingest_rh_and_gmaps.py         # Fusion Excel RH/Sport, Google Maps (cache) et chargement SQL UPSERT / --full-reset
│   ├── 02_generate_strava_history.py     # Génération de 3 600 activités historiques sur 12 mois glissants
│   ├── 04_kafka_slack_consumer.py        # Worker événementiel Kafka (ingestion MinIO + CDC Debezium + Slack + dbt)
│   ├── 05_register_debezium.py           # Configuration du Push S3 MinIO -> Kafka et du connecteur Debezium
│   ├── 06_insert_live_activity.py        # Insertion ou suppression manuelle d'activités de test (is_live=TRUE)
│   ├── 07_demo_controller.py             # Contrôleur de simulation (passage prime à 8 % ou reset à 5 %)
│   ├── 08_validate_e2e.py                # Suite complète des 7 tests automatisés de bout en bout
│   └── 09_strava_webhook_api.py          # API FastAPI (validation Pydantic + SQL, alertes FR et dépôt MinIO)
├── dbt/
│   └── sport_data/
│       ├── dbt_project.yml               # Configuration du projet dbt et variables métier
│       ├── profiles.yml                  # Connexion PostgreSQL (schéma cible analytics_dm)
│       ├── macros/
│       │   └── generate_schema_name.sql  # Force l'écriture directe dans le schéma analytics_dm
│       ├── models/
│       │   ├── staging/                  # Vues Silver : stg_employees.sql, stg_activities.sql, sources.yml
│       │   └── marts/                    # Tables Gold : dm_employee_benefits.sql, dm_monthly_kpis.sql, dm_commute_anomalies.sql
│       └── tests/                        # Tests SQL sur mesure (dates cohérentes, distances positives)
├── airflow/
│   └── dags/
│       ├── sport_data_pipeline.py        # DAG 1 (@daily minuit) : simulation taux de prime, reset live et dbt test
│       ├── hr_daily_sync.py              # DAG 2 (02h00) : synchronisation RH quotidienne UPSERT & calcul trajets
│       └── minio_archive_cleanup.py      # DAG 3 (manuel) : purge des archives MinIO processed/ et rejected/
└── powerbi/
    ├── kpi_sport_data_solution.pbip      # Projet Power BI Desktop connecté à analytics_dm
    ├── kpi_sport_data_solution.Report/   # Définition des 3 pages visuelles du tableau de bord
    └── kpi_sport_data_solution.SemanticModel/ # Modèle sémantique, relations et mesures DAX
```

---

## 4. Prérequis et installation étape par étape

### 4.1. Prérequis système et fichiers sources
* **Docker** et **Docker Compose** (moteur Linux actif, sous Linux ou Windows via Docker Desktop).
* **Python 3.12** installé sur la machine hôte.
* **Fichiers sources confidentiels :** placer les deux classeurs Excel fournis par l'entreprise (`Données+RH.xlsx` et `Données+Sportive.xlsx`) dans le dossier `data/raw/` (ces fichiers sont ignorés par Git pour protéger les données personnelles).

### 4.2. Clonage du dépôt et création de l'environnement Python
Exécuter les commandes suivantes depuis un terminal à la racine du dépôt :

```bash
git clone [https://github.com/GodiForge/p12-sport-data-solution-poc.git](https://github.com/GodiForge/p12-sport-data-solution-poc.git)
cd p12-sport-data-solution-poc

python -m venv .venv

# Activation sur Linux / macOS :
source .venv/bin/activate
# Activation sur Windows (PowerShell) :
# .\.venv\Scripts\Activate.ps1

python -m pip install --upgrade pip
pip install -r requirements.txt
```

### 4.3. Récupération des clés API / Webhooks et configuration du fichier `.env`

Copier le fichier modèle vers `.env` :

```bash
cp .env.example .env
```

Renseigner ensuite les clés externes dans `.env` :

1. **Clé Google Maps (`GOOGLE_MAPS_API_KEY`) :**
   * Créer ou sélectionner un projet sur [Google Cloud Console](https://console.cloud.google.com/) (avec facturation activée ; crédit mensuel gratuit inclus).
   * Ouvrir **API et services $\rightarrow$ Bibliothèque**, rechercher **`Routes API`** et cliquer sur **Activer**.
   * Ouvrir **API et services $\rightarrow$ Identifiants $\rightarrow$ Créer des identifiants $\rightarrow$ Clé API**, restreindre la clé à **`Routes API`**, puis copier la valeur (`AIzaSy...`) dans `.env`.
   * *(Note : si aucune clé n'est fournie, le script applique automatiquement un calcul de distance de repli par code postal autour de Lattes.)*
2. **Webhooks Slack (`SLACK_WEBHOOK_URL` et `SLACK_ALERT_WEBHOOK_URL`) :**
   * Créer deux canaux dans l'espace de travail Slack : **`#avantages-sportifs`** (félicitations) et **`#alertes-pipeline`** (alertes techniques et rejets).
   * Se rendre sur [api.slack.com/apps](https://api.slack.com/apps), cliquer sur **Create New App $\rightarrow$ From scratch**, puis activer **Incoming Webhooks** dans le menu de gauche.
   * Cliquer deux fois sur **Add New Webhook to Workspace** (une première fois vers `#avantages-sportifs`, une seconde fois vers `#alertes-pipeline`) et copier les deux URLs générées (`https://hooks.slack.com/services/...`) dans `.env`.
3. **Identifiants Webhook Strava *(optionnel en POC, prévu pour la production V2)* (`STRAVA_*`) :**
   * Créer une application sur [strava.com/settings/api](https://www.strava.com/settings/api) pour obtenir `STRAVA_CLIENT_ID`, `STRAVA_CLIENT_SECRET` et un `STRAVA_REFRESH_TOKEN` (scope `activity:read_all`), et choisir un jeton libre pour `STRAVA_WEBHOOK_VERIFY_TOKEN`.
   * Lors du passage en production V2, exposer `sds_fastapi` (`:8000`) en HTTPS et enregistrer l'URL de callback `/webhook/strava` auprès de l'API Strava (`POST /api/v3/push_subscriptions`).

---

## 5. Démarrage et alimentation de l'infrastructure (ordre exact)

Toutes les commandes ci-dessous s'exécutent depuis la racine du projet avec l'environnement virtuel `.venv` activé.

### Étape 1 — Construire et démarrer les 8 conteneurs Docker

```bash
docker compose up -d --build --wait
```

*Vérification :* les 8 conteneurs (`sds_postgres`, `sds_kafka`, `sds_minio`, `sds_debezium`, `sds_dbt`, `sds_python_consumer`, `sds_fastapi`, `sds_airflow`) doivent apparaître à l'état `Up` / `Healthy` via `docker ps`.

### Étape 2 — Autoriser l'accès au socket Docker et copier le projet `dbt`
Permet à Airflow et au worker Python de piloter `dbt` (et la synchronisation RH) dans les conteneurs cibles, et copie les modèles SQL dans `sds_dbt:/dbt_project` :

```bash
docker exec -u root sds_airflow chmod 666 /var/run/docker.sock
docker exec -u root sds_python_consumer chmod 666 /var/run/docker.sock

python -c "import io, subprocess, tarfile; from pathlib import Path; buf = io.BytesIO(); tf = tarfile.open(fileobj=buf, mode='w'); [tf.add(p, arcname=p.relative_to('dbt/sport_data').as_posix()) for p in Path('dbt/sport_data').rglob('*')]; tf.close(); subprocess.run(['docker', 'exec', '-w', '/', 'sds_dbt', 'sh', '-c', 'rm -rf /dbt_project && mkdir -p /dbt_project'], check=True); subprocess.run(['docker', 'exec', '-i', '-w', '/dbt_project', 'sds_dbt', 'tar', '-xf', '-'], input=buf.getvalue(), check=True)"
```

### Étape 3 — Charger les 161 salariés et générer l'historique sportif

1. **Ingestion RH (UPSERT) + calcul des distances Google Maps :**
   ```bash
   python -m src.01_ingest_rh_and_gmaps
   ```
   *Résultat attendu :* `161 salariés synchronisés` dans `raw_hr.employees` avec validation des trajets domicile-travail (`68` trajets valides, `NULL` SQL garanti pour les modes non éligibles).

2. **Génération des 3 600 activités historiques (12 mois glissants) :**
   ```bash
   python -m src.02_generate_strava_history
   ```
   *Résultat attendu :* `3600 activités historiques générées` dans `sport_tracking.sport_activities` (avec `is_live = FALSE`).

### Étape 4 — Construire les tables analytiques `dbt` (couche Gold)

```bash
docker exec sds_dbt dbt run
docker exec sds_dbt dbt test
```

*Résultat attendu :* `5` modèles créés dans `analytics_dm` et `8` tests qualité réussis (`PASS=8 WARN=0 ERROR=0`).

### Étape 5 — Activer Kafka, le Push S3 MinIO, Debezium CDC et les 3 DAGs Airflow

1. **Créer explicitement les deux topics Kafka :**
   ```bash
   docker exec sds_kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --create --if-not-exists --topic sds.minio.events --partitions 1 --replication-factor 1
   docker exec sds_kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --create --if-not-exists --topic sds.sport_tracking.sport_activities --partitions 1 --replication-factor 1
   ```

2. **Enregistrer la notification S3 native MinIO et le connecteur Debezium CDC :**
   ```bash
   python -m src.05_register_debezium
   docker restart sds_python_consumer
   python -c "import time; time.sleep(3)"
   docker exec -u root sds_python_consumer chmod 666 /var/run/docker.sock
   ```

3. **Activer les trois DAGs dans Apache Airflow :**
   ```bash
   docker exec sds_airflow airflow dags unpause sport_data_pipeline
   docker exec sds_airflow airflow dags unpause hr_daily_sync
   docker exec sds_airflow airflow dags unpause minio_archive_cleanup
   docker exec sds_airflow airflow dags reserialize
   ```

### Étape 6 — Valider l'ensemble de l'infrastructure (Tests End-to-End)

```bash
python -m src.08_validate_e2e
```

*Résultat attendu :* les 7 vérifications automatisées passent avec succès (`[SUCCÈS TOTAL]`) et génèrent le rapport `data/processed/e2e_validation_report.json`.

---

## 6. Accès aux interfaces web de supervision

Les identifiants indiqués ci-dessous correspondent aux **valeurs locales par défaut définies dans `.env.example`** pour le POC (à personnaliser dans `.env` hors environnement local).

| Service | URL locale | Identifiants POC (`.env.example`) | Usage |
| :--- | :--- | :--- | :--- |
| **Console MinIO (S3)** | `http://localhost:9001` | `minioadmin` / `MinioStrongPwd123!` | Consultation du bucket `strava-incoming` (`processed/` et `rejected/`) ou dépôt manuel de fichiers. |
| **Documentation FastAPI (V2)** | `http://localhost:8000/docs` | Aucun (accès direct) | Interface Swagger interactive pour tester la réception Webhook Strava (`POST /webhook/strava`). |
| **Apache Airflow** | `http://localhost:8080` | `admin` / `AirflowAdminPwd123!` | Pilotage des 3 DAGs : simulation taux ($5\,\% \rightarrow 8\,\%$), synchro RH UPSERT, reset et purge MinIO. |
| **Power BI Desktop** | `powerbi/kpi_sport_data_solution.pbip` | `sds_admin` / `ChangeMeStrongPwd123!` | Actualisation des tableaux de bord connectés à `localhost:5432` (`analytics_dm`). |

---

## 7. Fonctionnement détaillé des flux de bout en bout

Une fois les 8 conteneurs démarrés, l'ensemble de la chaîne fonctionne automatiquement sans intervention manuelle, selon trois circuits complémentaires :

### 7.1. Réception API temps réel et pare-feu qualité (`FastAPI` $\rightarrow$ `MinIO` / Quarantaine)
* **Point d'entrée externe (`sds_fastapi` sur `:8000`) :** exposé pour recevoir les événements envoyés par Strava (`GET /webhook/strava` pour le challenge de souscription OAuth2 et `POST /webhook/strava` pour les nouvelles séances) ou tout autre système applicatif tiers (testable via `http://localhost:8000/docs`).
* **Contrôle strict avant stockage :** à chaque requête `POST`, FastAPI valide le typage et les bornes via **Pydantic** (`distance_km >= 0`, `duration_min > 0`, interdiction des champs inconnus) et vérifie en direct dans **PostgreSQL** que le salarié (`raw_hr.employees`) et le sport existent.
* **Routage selon la validité :**
  * **Donnée valide (`HTTP 200`) :** l'API sérialise l'activité en JSON et la dépose à la racine du bucket MinIO **`strava-incoming`**, déclenchant aussitôt le circuit événementiel ci-dessous.
  * **Donnée aberrante ou salarié inconnu (`HTTP 422`) :** la requête est bloquée avant toute écriture en base. Le payload rejeté est archivé dans **`rejected/`** sur MinIO et une alerte détaillée est publiée instantanément dans Slack (**`#alertes-pipeline`**).

### 7.2. Traitement événementiel 100 % Push (`MinIO S3` $\rightarrow$ `Kafka` $\rightarrow$ `PostgreSQL` $\rightarrow$ `Debezium CDC` $\rightarrow$ `Slack` & `dbt`)
Ce circuit traite aussi bien les JSON déposés par FastAPI que les fichiers déposés directement dans MinIO (`.json` unitaire, `.csv` multi-salariés ou `.log` applicatif, comme ceux fournis dans `data/samples/`) :
* **Notification S3 native vers Kafka :** dès qu'un fichier arrive à la racine de `strava-incoming`, MinIO émet nativement un événement S3 dans le topic Kafka **`sds.minio.events`** (aucune boucle de scrutation).
* **Ingestion en base Bronze (`sds_python_consumer`) :** le worker Python consomme l'événement, contrôle chaque ligne (salarié connu, distance et durée cohérentes), insère les activités valides dans **`sport_tracking.sport_activities`** avec le marqueur **`is_live = TRUE`**, puis déplace le fichier source dans **`processed/`** (ou dans **`rejected/`** avec alerte sur `#alertes-pipeline` si une ligne est invalide).
* **Capture CDC en continu (`Debezium` $\rightarrow$ `Kafka`) :** PostgreSQL écrit l'insertion dans son journal de transactions (**WAL logique**). Le connecteur **Debezium** (`:8083`) capte ce changement et publie l'événement dans le topic Kafka **`sds.sport_tracking.sport_activities`**.
* **Animation Slack et recalcul Gold automatique :** le worker consomme l'événement CDC (filtré sur `is_live = TRUE`), publie un message de félicitations personnalisé sur Slack (**`#avantages-sportifs`**) et déclenche automatiquement **`dbt run`** suivi de **`dbt test`** (8 contrôles qualité).
* **Actualisation Power BI :** les tables du schéma Gold **`analytics_dm`** étant recalculées en moins de 2 secondes, un clic sur **Actualiser** dans **Power BI Desktop** met immédiatement à jour le compteur d'activités (ex. passage de `3 600` à `3 602` après l'import d'un lot CSV de deux séances) et l'éligibilité aux jours bien-être.

### 7.3. Orchestration quotidienne, calcul des trajets et simulation budgétaire (`Apache Airflow` & `Power BI`)
En complément du temps réel, **Apache Airflow** (`:8080`) pilote trois DAGs pour la maintenance et le pilotage financier :
* **Synchronisation RH quotidienne (`hr_daily_sync` à `02h00`) :** met à jour `raw_hr.employees` en mode **UPSERT** à partir des fichiers RH (nouvelles embauches, changements d'adresse, de salaire ou de mode de transport) **sans supprimer l'historique sportif**. Les distances domicile-Lattes sont calculées via **Google Maps Routes API** uniquement pour les nouvelles adresses grâce au cache local `gmaps_cache.json`, puis les seuils métier (`15 km` à pied/course, `25 km` à vélo/trottinette) sont réévalués.
* **Calcul nocturne et simulation budgétaire (`sport_data_pipeline` à minuit `@daily` ou à la demande) :**
  * **Exécution nocturne :** glisse automatiquement la fenêtre des **12 derniers mois (`365` jours)** pour recalculer l'éligibilité aux **5 jours bien-être** (`>= 15` séances) et vérifie les 8 tests qualité `dbt`.
  * **Simulation de taux sans modifier le code :** depuis l'interface Airflow (*Trigger DAG w/ config*), le paramètre `bonus_rate` permet de tester une hausse de la prime mobilité (par exemple `0.08` pour **8 %** au lieu de `0.05` pour **5 %**). Après actualisation dans **Power BI Desktop**, le budget annuel des primes passe de **172,48 K€** (`5 %`) à **275,97 K€** (`8 %`), et l'impact financier global de **284,41 K€** à **387,90 K€**.
  * **Réinitialisation :** le mode reset de `sport_data_pipeline` supprime les activités de test (`is_live = TRUE`) et replace le taux à `5 %`, ramenant la base à son socle initial de **3 600 activités** et **172,48 K€** de primes.
* **Purge des archives S3 (`minio_archive_cleanup`) :** permet de nettoyer ponctuellement les dossiers `processed/` et `rejected/` dans MinIO.