# TrendCast

### Observer l’intérêt pour les technologies. Comprendre leurs tendances. Prévoir leurs consultations à J+1.

**TrendCast est une plateforme académique Big Data qui relie collecte multi-source, stockage distribué, Machine Learning et tableaux de bord interactifs.** Elle associe une voie froide pour analyser l’historique et une voie chaude qui calcule réellement des prévisions pendant un replay Kafka.

![Kafka](https://img.shields.io/badge/Kafka-4.1.0-231F20)
![Spark](https://img.shields.io/badge/Spark-3.5.7-E25A1C)
![HDFS](https://img.shields.io/badge/HDFS-3.4.2-DAA520)
![Streamlit](https://img.shields.io/badge/Interface-Streamlit-FF4B4B)
![Python](https://img.shields.io/badge/Code-Python-3776AB)

[Découvrir le dashboard](dashboard/README.md) · [Comprendre la voie chaude](docs/HOT_PATH_REPLAY.md) · [Préparer la démonstration](docs/DEMONSTRATION_REPLAY.md) · [Consulter les résultats ML](analytics/ml/RESULTATS_CANDIDAT_J1.md)

![Dashboard TrendCast : vue d’ensemble](dashboard/captures/01-vue-ensemble.png)

## Ce que permet TrendCast

- **Explorer l’attention technologique** : volumes observés, évolution des consultations, comparaison des technologies et indicateurs historiques.
- **Distinguer popularité et tendance** : une technologie très consultée n’est pas nécessairement celle dont l’intérêt progresse le plus.
- **Prévoir les vues du lendemain** avec des modèles Spark ML sauvegardés et une politique explicite de secours et d’abstention.
- **Suivre un vrai traitement streaming** : observations publiées dans Kafka, inférence distribuée, persistance SQLite et actualisation automatique de l’interface.
- **Expliquer les résultats** grâce aux dates, routes ML, métriques d’évaluation, provenance et preuves de reprise.

## Architecture

```mermaid
flowchart TB
    Sources[Wikimedia · Hacker News · Google Trends] --> Collecte[Collecte Python · validation · automatisation]
    Collecte --> Kafka[Kafka : événements validés]
    Kafka --> Bronze[Spark Structured Streaming → HDFS Bronze]
    Bronze --> Silver[Spark batch → Silver]
    Silver --> Gold[Gold · indicateurs historiques · dataset ML]
    Gold --> ML[Entraînement et évaluation Spark ML]
    ML --> Modeles[Modèles sauvegardés dans HDFS]
    Hist[Export historique vérifié] --> Replay[Producteur de replay]
    Replay --> Topic[Kafka : topic replay isolé]
    Topic --> Hot[Spark Structured Streaming · horloge logique]
    Modeles --> Hot
    Hot --> DB[SQLite : sessions · observations · prédictions]
    Hist --> Batch[Spark SQL : indicateurs batch]
    Batch --> DB
    DB --> UI[Dashboard Streamlit · Plotly]
    Gold --> UI
```

Le cluster Docker comprend **un Spark Master, deux Workers, un NameNode et deux DataNodes**, avec réplication HDFS de deux copies. Le replay réutilise ce cluster et possède son propre topic et son propre checkpoint. SQLite est une base locale de restitution, pas une base distribuée.

## Deux façons d’explorer le projet

| Mode | Contenu |
|---|---|
| **Historique** | Vue d’ensemble, tendances, exploration, prévisions, évaluation ML et sources/pipeline. Fonctionne avec la release vérifiée après préparation ; accepte aussi des exports Gold. |
| **Streaming Replay** | Sessions, progression, routes, Technology Radar, prévisions fraîchement calculées, latences et comparaison aux observations devenues admissibles. Nécessite le cluster et la base alimentée par Spark. |

Le dashboard propose des filtres, des sélections croisées, des graphiques Plotly et des exports CSV. Les données absentes sont signalées plutôt que remplacées par zéro.

![Évaluation des modèles](dashboard/captures/05-evaluation.png)

## Machine Learning : une politique explicable

Pour une décision au jour **J**, la cible est **J+1**. Le moteur applique le contrat existant sans réentraînement pendant le streaming.

| Observation admissible | Route |
|---|---|
| J−1 disponible | Random Forest sur cible logarithmique |
| J−1 absent, J−2 disponible | Decision Tree V2 de secours |
| Aucun historique récent admissible | Abstention explicite |

Les quatre features finales sont `latest_views`, `latest_age`, `weekday_sin`, `weekday_cos`. La direction compare la prévision à une médiane historique ; le Trend Score mesure l’écart relatif des dernières vues à cette référence. Le classement statistique n’est pas une sortie directe de la Random Forest.

La coupure est stricte : `available_at < prediction_timestamp`. Une observation future ou arrivée trop tard ne doit pas influencer une décision passée. Les décisions enregistrées restent figées.

### Résultats scientifiques documentés

Sur la campagne J−1 simulée de **2 520 observations** : MAE **1 776,20 vues**, RMSE **9 791,86 vues**, R² **0,774**, gain MAE de **27,84 %** face à la référence hebdomadaire. Le candidat conserve son statut scientifique `shadow_candidate`. Les protocoles, limites et populations sont détaillés dans les [résultats ML](analytics/ml/RESULTATS_CANDIDAT_J1.md).

## Replay historique : données anciennes, calculs réellement exécutés

La démonstration utilise **1 100 observations réelles, 20 technologies et 55 jours**, du 30 septembre au 23 novembre 2026. Elles sont extraites exclusivement des labels observés `target` de la release vérifiée. Aucune ancienne prévision n’est publiée à la place d’une observation.

La disponibilité historique est **simulée** ; le transport Kafka, l’inférence Spark, la persistance et l’actualisation sont réels. Cette période ayant servi au développement du modèle, le replay est une démonstration technique et **ne constitue pas une nouvelle validation indépendante** ni une surveillance API actuelle.

### Ce qui a été vérifié

| Vérification | Preuve observée lors de la recette |
|---|---|
| Exécution distribuée | Deux Workers et modèles chargés depuis HDFS |
| Routes normales et dégradées | 60 J−1 ; puis 30 J−1, 15 J−2 et 15 abstentions sur trois décisions |
| Parité batch/streaming | 18 décisions comparées, puis trois décisions après optimisation ; tolérances 1e−10 relative et 1e−8 absolue |
| Reprise et doublons | Arrêt/redémarrage depuis checkpoint et 604 messages republiés sans duplication des décisions |
| Intégrité temporelle | Cas exactement à la coupure, après la coupure et observation future testés via Kafka |
| Restitution batch | 20 agrégats Spark SQL couvrant les 1 100 observations |
| Actualisation de l’interface | Une arrivée observée 1,96 s après l’horodatage de persistance, sans rechargement |
| Latence après optimisation | Trois décisions : 18,33 s, 15,01 s et 8,45 s ; moyenne 13,93 s |

Ces mesures dépendent de la machine, de la file d’attente et du démarrage. Elles ne sont pas des garanties de performance. Les journaux et bases d’exécution restent locaux ; les méthodes et résultats sont documentés dans le [rapport de voie chaude](docs/HOT_PATH_REPLAY.md) et le [tableau de conformité](docs/CONFORMITE_SOUTENANCE.md).

## Démarrage rapide : dashboard historique

Prérequis : Git et Python 3.13 pour l’environnement du dashboard validé. Les commandes suivantes sont prévues pour **Windows PowerShell**, depuis un nouveau clone.

```powershell
git clone https://github.com/Urgsalman/trendcast-big-data-platform.git
Set-Location trendcast-big-data-platform
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r dashboard/requirements.txt
.\dashboard\prepare.ps1
.\dashboard\start.ps1
```

Ouvrir **http://localhost:8501**. Le script télécharge la [release ML r2](https://github.com/Urgsalman/trendcast-big-data-platform/releases/tag/hala-ml-j1-20261126-r2), vérifie son SHA256 et conserve l’archive sous `shared_data/dashboard/`, ignoré par Git. Après préparation, le mode historique peut fonctionner hors ligne.

## Démarrer le replay distribué

Prérequis supplémentaires : Docker Desktop démarré, Docker Compose compatible avec `!override`, ports disponibles et ressources suffisantes pour le cluster. La construction initiale télécharge plusieurs images volumineuses ; la terminer avant la soutenance.

```powershell
# Préparer les données observées depuis la release vérifiée
.\.venv\Scripts\python.exe -m streaming.prepare_observations

# Construire les images et démarrer le cluster existant
docker compose build spark-master namenode
docker compose -f docker-compose.yml -f streaming/compose.yml up -d kafka namenode datanode-1 datanode-2 hdfs-init spark-master spark-worker-1 spark-worker-2

# Dashboard Docker, sur un port distinct du lancement local
$env:TRENDCAST_DASHBOARD_PORT = '8502'
docker compose -p trendcast-dashboard-validation -f dashboard/compose.yml up -d --build

# Préparation batch, modèles, scénarios et validation de parité
.\streaming\demo.ps1 -Scenario both
```

Ouvrir **http://localhost:8502**, choisir **Streaming Replay**, puis la session souhaitée. Le script vérifie les Workers, installe les modèles avec contrôle d’intégrité, prépare les indicateurs batch et lance les scénarios. Ses étapes ont été exécutées individuellement ; son enchaînement complet reste à recetter sur une installation neuve. `-SkipValidation` évite la recette de parité pendant une présentation déjà préparée.

| Service | Adresse locale |
|---|---|
| Dashboard historique local | http://localhost:8501 |
| Dashboard Docker de démonstration | http://localhost:8502 |
| Spark Master avec overlay replay | http://localhost:18080 |
| NameNode | http://localhost:9870 |
| Kafka depuis le poste | `localhost:9092` |

L’overlay utilise `18080` car Windows réservait `8080` sur le poste de validation. Les sondes du dashboard Docker peuvent rester indisponibles si son réseau est distinct de celui du cluster ; cela ne bloque pas la lecture SQLite du replay.

### Arrêt et reprise du consommateur

```powershell
docker compose -f docker-compose.yml -f streaming/compose.yml stop replay-consumer
docker compose -f docker-compose.yml -f streaming/compose.yml start replay-consumer
```

Conserver la base, les volumes et les checkpoints. Un identifiant de session ne doit être réutilisé qu’avec une configuration identique. Les lectures concurrentes de la base WAL doivent rester côté Linux/Docker ; éviter d’ouvrir cette même base avec un client SQLite Windows pendant son écriture.

## Organisation du dépôt

```text
analytics/       Analyses Spark SQL, dataset ML, modèles et résultats
config/          Schémas des événements
infra/           Images et configuration Spark/HDFS
ingestion/       Collecteurs, validation, automatisation et producteur replay
processing/      Transformations Bronze → Silver et contrôles qualité
storage/         Archivage Kafka → HDFS Bronze et reprise
streaming/       Horloge, consommateur, SQLite, tests et démonstration
dashboard/       Interface Streamlit, graphiques Plotly et tests
docs/            Architecture exécutée, conformité et guide de soutenance
shared_data/     Données et preuves locales, exclues de Git
```

## Tests et validation

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s streaming/tests -v
.\.venv\Scripts\python.exe -m unittest discover -s dashboard/tests -v
```

Les tests d’intégration nécessitent Kafka, Spark, les modèles et le dashboard Docker actifs. Ils publient de nouvelles sessions isolées.

```powershell
.\.venv\Scripts\python.exe -m streaming.integration_checks
.\.venv\Scripts\python.exe -m pip install playwright==1.56.0
.\.venv\Scripts\python.exe dashboard/tests/replay_live_check.py
```

Le test navigateur utilise Edge installé sur Windows. Les validations spécifiques de la voie froide sont détaillées dans [storage/VALIDATION.md](storage/VALIDATION.md). Les prérequis propres à la collecte se trouvent dans [ingestion/README_AUTOMATION.md](ingestion/README_AUTOMATION.md).

## Contributions et intégration

| Contribution | Périmètre |
|---|---|
| Soulaimane | Ingestion multi-source, traitements Silver/Gold et données historiques |
| Zakaria | Automatisation, infrastructure Spark/HDFS et archivage Bronze |
| Hala | Analytics, Feature Engineering, entraînement, évaluation et livraison des modèles |
| Nadir | Intégration de la restitution, dashboard et voie chaude de replay |

`main` rassemble les branches de collecte, infrastructure, ML, présentation, dashboard et replay. Les branches personnelles restent conservées ; leurs historiques ne sont pas réécrits. Le [guide initial de présentation](docs/PRESENTATION_INITIALE.md) est archivé pour conserver sa contribution, avec ses états historiques explicitement signalés.

## Documentation approfondie

- [Ingestion et automatisation](ingestion/README_AUTOMATION.md)
- [Infrastructure et stockage Bronze](storage/README.md)
- [Architecture Analytics et ML](analytics/ml/README.md)
- [Installation et contrat du candidat J−1](analytics/ml/PASSATION_CANDIDAT_J1.md)
- [Dashboard : architecture, filtres et sources](dashboard/README.md)
- [Voie chaude : résultats, mesures et limitations](docs/HOT_PATH_REPLAY.md)
- [Démonstration de soutenance](docs/DEMONSTRATION_REPLAY.md)
- [Conformité aux exigences académiques](docs/CONFORMITE_SOUTENANCE.md)

Projet universitaire **Big Data Plateformes & Analytics**. Les modèles et données lourdes sont distribués séparément via la release ; les secrets, bases locales et checkpoints ne sont pas publiés dans le dépôt.
