# POC « Avantages Sportifs » — Sport Data Solution

**Projet P12 — Gérez un projet d'infrastructure**  
**Entreprise :** Sport Data Solution (Lattes, Hérault — 161 salariés)  


---

## 1. Présentation du projet et objectifs métier

Ce dépôt contient l'infrastructure complète et reproductible du Proof of Concept (POC) **« Avantages Sportifs »** conçu pour l'entreprise **Sport Data Solution**. L'objectif est d'automatiser la collecte des activités physiques des salariés, de vérifier leur éligibilité aux avantages sociaux et de fournir des indicateurs fiables à la direction et aux ressources humaines.

### Règles métier implémentées
* **Prime « Mobilité Douce » (5 % du salaire brut annuel, simulable jusqu'à 8 % dans Airflow) :** attribuée aux salariés déclarant venir travailler à pied, en course à pied ($\le 15\text{ km}$), à vélo, en trottinette ou assimilé ($\le 25\text{ km}$). Les distances réelles sont calculées depuis le domicile jusqu'au siège de Lattes via **Google Maps Routes API** (avec repli géographique par code postal).
* **Jours « Bien-Être » (5 jours supplémentaires par an) :** attribués aux salariés ayant enregistré au moins **15 activités sportives** sur les 12 derniers mois glissants.
* **Animation interne & gouvernance :** félicitations automatiques publiées sur **Slack** (`#avantages-sportifs`) à chaque nouvelle séance valide, et alertes immédiates sur `#alertes-pipeline` en cas de donnée aberrante ou d'incident technique.

---

## 2. Architecture technique (8 conteneurs Docker · Médaillon Bronze / Silver / Gold)

L'infrastructure repose sur une architecture **médaillon** (**Bronze** $\rightarrow$ **Silver** $\rightarrow$ **Gold**) 100 % pilotée par événements, sans aucune boucle de scrutation (*polling*). Le diagramme ci-dessous est rendu graphiquement par GitHub (Mermaid) :

```mermaid
flowchart LR
    subgraph SRC["1 · Sources & Entrées"]
        direction TB
        XLS["📄 Fichiers Excel RH & Sport<br/>(161 salariés)"]
        POC["📂 Dépôt manuel MinIO<br/>(.json / .csv / .log)"]
        API["🌐 Webhook Strava V2<br/>FastAPI (:8000 /docs)"]
    end

    subgraph BRONZE["2 · Couche BRONZE (Données brutes & Streaming)"]
        direction TB
        MINIO["🪣 MinIO S3 (:9000 / :9001)<br/>Bucket strava-incoming<br/>(processed/ & rejected/)"]
        KAFKA["📨 Apache Kafka (:9092)<br/>Topics sds.minio.events & CDC"]
        PG_RAW["🗄️ PostgreSQL 16 (:5432)<br/>Schémas bruts :<br/>raw_hr & sport_tracking"]
        DBZ["🔄 Debezium CDC (:8083)<br/>Capture WAL PostgreSQL"]
        WORKER["⚙️ Worker Python<br/>(sds_python_consumer)"]
    end

    subgraph SILVER["3 · Couche SILVER (Nettoyage & Standardisation)"]
        direction TB
        GMAPS["🗺️ Google Maps Routes API<br/>Calcul & validation distances"]
        DBT_STG["📐 dbt Staging (Vues SQL)<br/>stg_employees & stg_activities"]
    end

    subgraph GOLD["4 · Couche GOLD (Décisionnel, Alertes & BI)"]
        direction TB
        DBT_MART["🏆 dbt Marts (analytics_dm)<br/>dm_employee_benefits<br/>dm_monthly_kpis<br/>dm_commute_anomalies"]
        DBT_TEST["✅ dbt Test (8 contrôles)<br/>Qualité bloquante"]
        AIRFLOW["⏱️ Apache Airflow (:8080)<br/>Batch @daily, Taux 5%→8% & Reset"]
        PBI["📊 Power BI Desktop<br/>Rapport 3 pages"]
        SLACK_OK["💬 Slack #avantages-sportifs<br/>Félicitations temps réel"]
        SLACK_ERR["🚨 Slack #alertes-pipeline<br/>Rejets & incidents"]
    end

    %% Flux d'entrée
    XLS --> GMAPS --> PG_RAW
    POC --> MINIO
    API -->|"Valide (200)"| MINIO
    API -.->|"Rejet 422"| SLACK_ERR

    %% Flux Bronze temps réel
    MINIO -->|"Notification S3 native"| KAFKA
    KAFKA --> WORKER
    WORKER -->|"Données valides"| PG_RAW
    WORKER -.->|"Fichier invalide"| SLACK_ERR
    PG_RAW -->|"WAL logical"| DBZ --> KAFKA

    %% Flux Silver & Gold
    PG_RAW --> DBT_STG --> DBT_MART --> DBT_TEST --> PBI
    AIRFLOW -->|"Orchestration & Simulation"| DBT_STG
    WORKER -->|"Relance dbt & Slack"| DBT_STG
    WORKER -->|"Nouvelle séance"| SLACK_OK

    %% Couleurs par couche médaillon
    classDef bronze fill:#fdf3e7,stroke:#d97706,stroke-width:2px,color:#1f2937;
    classDef silver fill:#f1f5f9,stroke:#64748b,stroke-width:2px,color:#1f2937;
    classDef gold fill:#fefce8,stroke:#ca8a04,stroke-width:2px,color:#1f2937;
    class MINIO,KAFKA,PG_RAW,DBZ,WORKER bronze;
    class GMAPS,DBT_STG silver;
    class DBT_MART,DBT_TEST,AIRFLOW,PBI,SLACK_OK,SLACK_ERR gold;
```

### Correspondance des couches Médaillon

| Couche | Schémas / Emplacements | Contenu et transformations réalisées |
| :--- | :--- | :--- |
| **🥉 Bronze (Brut)** | MinIO (`strava-incoming`) + PostgreSQL (`raw_hr`, `sport_tracking`) | Réception des fichiers Excel RH/Sport, des fichiers `.json`/`.csv`/`.log` via MinIO et des requêtes HTTP via FastAPI (`:8000`). Stockage des données brutes (`employees`, `sport_activities`) et transport événementiel via **Kafka** et **Debezium CDC**. |
| **🥈 Silver (Préparé)** | Cache Google Maps + Vues `dbt` (`stg_employees`, `stg_activities`) | Contrôle des distances domicile-Lattes via **Google Maps Routes API**, typage des montants, conversion des mètres en kilomètres (`distance_km`), calcul des durées en minutes (`duration_min`) et extraction de la période (`year_month`). |
| **🥇 Gold (Décisionnel)** | PostgreSQL (`analytics_dm`) + **Power BI** + **Slack** | Tables finales prêtes pour l'analyse (`dm_employee_benefits`, `dm_monthly_kpis`, `dm_commute_anomalies`), validées par **8 tests qualité `dbt`**, pilotées par **Airflow** et restituées dans **Power BI** et **Slack**. |

### Rôle détaillé des 8 conteneurs Docker

| # | Nom du conteneur | Technologie / Image | Rôle exact dans l'infrastructure |
| :--- | :--- | :--- | :--- |
| **1** | `sds_postgres` | `postgres:16-alpine` | Héberge la base métier `sport_data_db` (`raw_hr`, `sport_tracking`, `analytics_dm`) avec journalisation logique (`wal_level=logical`) ainsi que la base interne d'Airflow. |
| **2** | `sds_kafka` | `apache/kafka:3.9.1` | Broker de messages en mode KRaft (`:9092`) transportant les événements S3 (`sds.minio.events`) et les changements de base de données (`sds.sport_tracking.sport_activities`). |
| **3** | `sds_minio` | `pgsty/silo` (S3) | Stockage objet compatible S3 (`:9000` API, `:9001` console web) recevant les fichiers bruts dans le bucket `strava-incoming` et émettant nativement des notifications vers Kafka. |
| **4** | `sds_debezium` | `quay.io/debezium/connect:2.6` | Connecteur Change Data Capture (`:8083`) lisant le journal WAL de PostgreSQL pour publier en temps réel chaque nouvelle activité sportive dans Kafka. |
| **5** | `sds_dbt` | `ghcr.io/dbt-labs/dbt-postgres:1.8.2` | Exécute les transformations SQL (`dbt run`) et les **8 tests de qualité** (`dbt test`) pour alimenter le datamart `analytics_dm`. |
| **6** | `sds_python_consumer` | `sds_worker:latest` (Python 3.12) | Worker événementiel unique : lit les fichiers déposés dans MinIO, contrôle leur cohérence, insère en base (`processed/`) ou met en quarantaine (`rejected/`), publie sur Slack et relance `dbt`. |
| **7** | `sds_airflow` | `apache/airflow:2.9.3-python3.12` | Orchestrateur (`:8080`) gérant le batch quotidien (`@daily`), la simulation du taux de prime ($5\,\% \rightarrow 8\,\%$), la réinitialisation des tests et la purge des archives MinIO. |
| **8** | `sds_fastapi` | `sds_worker:latest` (FastAPI) | Porte d'entrée HTTP (`:8000`) préparée pour le Webhook Strava : contrôle les types avec **Pydantic** et vérifie l'existence du salarié et du sport dans **PostgreSQL** avant dépôt dans MinIO. |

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
│   ├── samples/                          # Jeu d'échantillons prêt pour les démonstrations
│   │   ├── 1_course_juliette_strava.json # Activité unitaire valide (JSON)
│   │   ├── 2_lot_strava_equipe.csv       # Lot multi-salariés valide (CSV)
│   │   ├── 3_flux_applicatif.log         # Flux applicatif valide (LOG)
│   │   └── 4_course_en_erreur.json       # Activité invalide (distance et durée négatives)
│   └── processed/                        # Cache Google Maps, export CSV validé et rapport E2E
├── src/
│   ├── config.py                         # Chargement centralisé du .env et des règles métier YAML
│   ├── 01_ingest_rh_and_gmaps.py         # Fusion Excel RH/Sport, calcul distances Google Maps et chargement SQL
│   ├── 02_generate_strava_history.py     # Génération de 3 600 activités historiques sur 12 mois glissants
│   ├── 04_kafka_slack_consumer.py        # Worker événementiel Kafka (ingestion MinIO + CDC Debezium + Slack + dbt)
│   ├── 05_register_debezium.py           # Configuration du Push S3 MinIO -> Kafka et du connecteur Debezium
│   ├── 06_insert_live_activity.py        # Insertion ou suppression manuelle d'activités de test (is_live=TRUE)
│   ├── 07_demo_controller.py             # Contrôleur de démonstration (passage prime à 8 % ou reset à 5 %)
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
│       ├── sport_data_pipeline.py        # DAG principal : simulation taux de prime, reset live et dbt test
│       └── minio_archive_cleanup.py      # DAG de maintenance : purge des archives MinIO processed/ et rejected/
└── powerbi/
    ├── kpi_sport_data_solution.pbip      # Projet Power BI Desktop connecté à analytics_dm
    ├── kpi_sport_data_solution.Report/   # Définition des 3 pages visuelles du tableau de bord
    └── kpi_sport_data_solution.SemanticModel/ # Modèle sémantique, relations et mesures DAX
```

---

## 4. Prérequis et installation étape par étape

### 4.1. Prérequis système et fichiers sources
* **Docker Desktop** démarré (moteur Linux activé).
* **Python 3.12** installé sur le poste.
* **Fichiers sources confidentiels :** placer les deux classeurs Excel fournis par l'entreprise (`Données+RH.xlsx` et `Données+Sportive.xlsx`) dans le dossier `data/raw/` (ces fichiers sont ignorés par Git pour protéger les données personnelles).

### 4.2. Clonage du dépôt et création de l'environnement Python
Ouvrir un terminal **PowerShell** et exécuter les commandes suivantes :

```powershell
git clone https://github.com/GodiForge/p12-sport-data-solution-poc.git
cd p12-sport-data-solution-poc

python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

### 4.3. Configuration des variables d'environnement (`.env`)
Copier le modèle `.env.example` vers `.env` :

```powershell
Copy-Item .env.example .env
```

Ouvrir le fichier `.env` et renseigner les clés externes :
1. **`GOOGLE_MAPS_API_KEY` :** clé générée depuis Google Cloud Console avec uniquement l'API **Routes API** activée.
2. **`SLACK_WEBHOOK_URL` :** URL du *Incoming Webhook* Slack pointant vers le canal `#avantages-sportifs`.
3. **`SLACK_ALERT_WEBHOOK_URL` :** URL du *Incoming Webhook* Slack pointant vers le canal `#alertes-pipeline`.
4. *(Optionnel en POC)* **`STRAVA_*` :** identifiants d'application Strava pour le passage en production V2.

---

## 5. Démarrage et alimentation de l'infrastructure (ordre exact)

Toutes les commandes ci-dessous s'exécutent depuis la racine du projet dans PowerShell (avec `.venv` activé et `$env:PYTHONPATH = "."`).

### Étape 1 — Construire et démarrer les 8 conteneurs Docker

```powershell
$env:PYTHONPATH = "."
$env:PYTHONUTF8 = "1"

docker compose up -d --build --wait
```

*Vérification :* les 8 conteneurs (`sds_postgres`, `sds_kafka`, `sds_minio`, `sds_debezium`, `sds_dbt`, `sds_python_consumer`, `sds_fastapi`, `sds_airflow`) doivent apparaître à l'état `Up` / `Healthy` via `docker ps`.

### Étape 2 — Autoriser l'accès au socket Docker et copier le projet `dbt`
Permet à Airflow et au worker Python d'exécuter `dbt` dans `sds_dbt`, et charge les modèles SQL dans le conteneur :

```powershell
docker exec -u root sds_airflow chmod 666 /var/run/docker.sock
docker exec -u root sds_python_consumer chmod 666 /var/run/docker.sock

python -c "import io, subprocess, tarfile; from pathlib import Path; buf = io.BytesIO(); tf = tarfile.open(fileobj=buf, mode='w'); [tf.add(p, arcname=p.relative_to('dbt/sport_data').as_posix()) for p in Path('dbt/sport_data').rglob('*')]; tf.close(); subprocess.run(['docker', 'exec', '-w', '/', 'sds_dbt', 'sh', '-c', 'rm -rf /dbt_project && mkdir -p /dbt_project'], check=True); subprocess.run(['docker', 'exec', '-i', '-w', '/dbt_project', 'sds_dbt', 'tar', '-xf', '-'], input=buf.getvalue(), check=True)"
```

### Étape 3 — Charger les 161 salariés et générer l'historique sportif

1. **Ingestion RH + calcul des distances Google Maps :**
   ```powershell
   python -m src.01_ingest_rh_and_gmaps
   ```
   *Résultat attendu :* `161 salariés chargés` dans `raw_hr.employees` avec validation des trajets domicile-travail.

2. **Génération des 3 600 activités historiques (12 mois glissants) :**
   ```powershell
   python -m src.02_generate_strava_history
   ```
   *Résultat attendu :* `3600 activités historiques générées` dans `sport_tracking.sport_activities`.

### Étape 4 — Construire les tables analytiques `dbt` (couche Gold)

```powershell
docker exec sds_dbt dbt run
docker exec sds_dbt dbt test
```

*Résultat attendu :* `5` modèles créés dans `analytics_dm` et `8` tests qualité réussis (`PASS=8 WARN=0 ERROR=0`).

### Étape 5 — Activer Kafka, le Push S3 MinIO, Debezium CDC et Airflow

1. **Créer explicitement les deux topics Kafka :**
   ```powershell
   docker exec sds_kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --create --if-not-exists --topic sds.minio.events --partitions 1 --replication-factor 1
   docker exec sds_kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --create --if-not-exists --topic sds.sport_tracking.sport_activities --partitions 1 --replication-factor 1
   ```

2. **Enregistrer la notification S3 native MinIO et le connecteur Debezium CDC :**
   ```powershell
   python -m src.05_register_debezium
   docker restart sds_python_consumer
   Start-Sleep -Seconds 3
   docker exec -u root sds_python_consumer chmod 666 /var/run/docker.sock
   ```

3. **Activer les deux DAGs dans Apache Airflow :**
   ```powershell
   docker exec sds_airflow airflow dags unpause sport_data_pipeline
   docker exec sds_airflow airflow dags unpause minio_archive_cleanup
   docker exec sds_airflow airflow dags reserialize
   ```

### Étape 6 — Valider l'ensemble de l'infrastructure (Tests End-to-End)

```powershell
python -m src.08_validate_e2e
```

*Résultat attendu :* les 7 vérifications automatisées passent avec succès (`[SUCCÈS TOTAL]`) et génèrent le rapport `data/processed/e2e_validation_report.json`.

---

## 6. Accès aux interfaces web de supervision

| Service | URL locale | Identifiants par défaut (`.env`) | Usage |
| :--- | :--- | :--- | :--- |
| **Console MinIO (S3)** | `http://localhost:9001` | `minioadmin` / `MinioStrongPwd123!` | Dépôt manuel de fichiers et consultation de `processed/` et `rejected/`. |
| **Documentation FastAPI (V2)** | `http://localhost:8000/docs` | Aucun (accès direct) | Interface interactive Swagger pour tester l'ingestion Webhook Strava. |
| **Apache Airflow** | `http://localhost:8080` | `admin` / `AirflowAdminPwd123!` | Déclenchement des simulations de taux de prime ($5\,\% \rightarrow 8\,\%$), reset et purge MinIO. |
| **Power BI Desktop** | `powerbi/kpi_sport_data_solution.pbip` | `sds_admin` / `ChangeMeStrongPwd123!` | Actualisation des tableaux de bord connectés à `localhost:5432` (`analytics_dm`). |

---

## 7. Scénarios de démonstration pas à pas

### Démonstration 1 — Ingestion par lot CSV via MinIO (Flux Push S3 $\rightarrow$ Kafka $\rightarrow$ Slack & Power BI)
Cette démonstration illustre l'intégration automatique d'un fichier multi-salariés déposé dans la zone brute S3.

1. **Ouvrir l'interface MinIO :** accéder à `http://localhost:9001`, se connecter et ouvrir le bucket **`strava-incoming`**.
2. **Sélectionner le fichier CSV d'échantillon :** sur le poste local, naviguer dans le dossier du projet jusqu'à :
   ```text
   p12-sport-data-solution-poc\data\samples\2_lot_strava_equipe.csv
   ```
   *(Ce fichier contient deux activités valides : une sortie vélo de 24,5 km pour **Alexandre Garnier** et une randonnée de 9,2 km pour **Camille Laurent**.)*
3. **Déposer le fichier à la racine du bucket :** dans la fenêtre MinIO, cliquer sur **Upload** $\rightarrow$ **Upload File** (ou glisser-déposer directement le fichier **à la racine** de `strava-incoming`, en dehors des sous-dossiers `samples/`, `processed/` ou `rejected/`).
4. **Observer le traitement automatique en quelques secondes :**
   * **MinIO :** dès l'actualisation de la liste, `2_lot_strava_equipe.csv` disparaît de la racine et se retrouve archivé avec un horodatage dans le sous-dossier **`processed/`**.
   * **Slack (`#avantages-sportifs`) :** deux messages de félicitations personnalisés apparaissent automatiquement pour *Alexandre Garnier* et *Camille Laurent*.
   * **Power BI Desktop :** ouvrir `powerbi/kpi_sport_data_solution.pbip` et cliquer sur **Actualiser** dans le ruban **Accueil** ; le compteur total d'activités passe immédiatement de **3 600** à **3 602**.

### Démonstration 2 — Ingestion temps réel V2 via FastAPI (Cas valide vs Valeur aberrante)
Cette démonstration illustre le point d'entrée HTTP prêt pour le Webhook Strava, agissant comme pare-feu qualité grâce à **Pydantic** et à la vérification dynamique en base **PostgreSQL**.

1. **Ouvrir l'interface Swagger de FastAPI :** accéder à `http://localhost:8000/docs`, cliquer sur le bloc vert **`POST /webhook/strava`**, puis sur le bouton **Try it out**. Un modèle JSON pré-rempli apparaît :
   ```json
   {
     "employee_name": "Juliette Mendes",
     "sport_type": "Course à pied",
     "distance_km": 10.8,
     "duration_min": 46,
     "comment": "Belle course à pied !"
   }
   ```

#### Cas A — Saisie d'une valeur valide (`HTTP 200`)
1. Modifier librement le texte du champ `"comment"` (par exemple : `"Sortie Strava validée via FastAPI !"`), tout en conservant un salarié existant dans la base RH et des valeurs cohérentes.
2. Cliquer sur **Execute** :
   * **Réponse API :** FastAPI renvoie un code **`200`** (`"status": "accepted"`) et dépose un fichier `strava_webhook_....json` à la racine du bucket MinIO `strava-incoming`.
   * **Chaîne événementielle :** MinIO déclenche Kafka $\rightarrow$ PostgreSQL $\rightarrow$ Debezium $\rightarrow$ publication immédiate du message de félicitations de *Juliette Mendes* dans **Slack (`#avantages-sportifs`)** et recalcul automatique des modèles `dbt` pour **Power BI**.

#### Cas B — Saisie d'une valeur aberrante (`HTTP 422` & Alerte Slack `#alertes-pipeline`)
1. Dans le même formulaire JSON sur `/docs`, remplacer `"duration_min": 46` par une valeur incohérente **`"duration_min": -46`** (ou saisir un salarié inconnu comme `"employee_name": "Jean Inconnu"`).
2. Cliquer sur **Execute** :
   * **Blocage immédiat par FastAPI :** l'API rejette la requête avec un code **`422 Unprocessable Entity`** et affiche un message explicite en français (*« La valeur doit être strictement supérieure à 0. »*).
   * **Quarantaine MinIO :** le JSON rejeté est automatiquement archivé dans le sous-dossier **`rejected/`** (`rejected/webhook_rejete_....json`) pour audit.
   * **Notification immédiate sur Slack (`#alertes-pipeline`) :** une alerte rouge (`🚨 ALERTE WEBHOOK API (FastAPI) — COURSE NON ENREGISTRÉE 🚨`) est publiée dans le canal de supervision avec le détail exact de l'anomalie, garantissant qu'aucune donnée fausse n'est écrite dans PostgreSQL ni affichée dans Power BI.

### Démonstration 3 — Simulation financière et réinitialisation via Apache Airflow
1. Ouvrir `http://localhost:8080` (`admin` / `AirflowAdminPwd123!`) et sélectionner le DAG **`sport_data_pipeline`**.
2. **Simuler une hausse de prime à 8 % :** cliquer sur **Trigger DAG w/ config**, laisser le mode `1 - Calculer les primes...`, saisir **`0.08`** dans `bonus_rate` et valider. Après actualisation dans **Power BI Desktop**, le budget total des primes passe automatiquement de **5 %** à **8 %**.
3. **Remettre l'environnement à l'état initial :** relancer **Trigger DAG w/ config** en choisissant le mode `2 - Reset complet (Supprimer les courses live + remettre le taux à 5 %)`. Toutes les courses de démonstration (`is_live = TRUE`) sont supprimées et la base revient exactement à **3 600 activités** et **5 %**.