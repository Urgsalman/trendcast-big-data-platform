# TrendCast · Dashboard analytique

TrendCast suit l’attention portée à 20 technologies sur Wikipédia anglophone. L’application relie les observations historiques, la prévision du lendemain et le classement relatif. La sélection d’une page depuis un graphique se propage à l’exploration et au replay. Hacker News et Google Trends disposent de vues descriptives indépendantes.

## Lancer sur Windows

Depuis la racine du dépôt sur `feature/trendcast-dashboard`, avec Python 3.13 et PowerShell :

```powershell
py -3.13 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r dashboard/requirements.txt
.\dashboard\prepare.ps1
.\dashboard\start.ps1
```

Ouvrir [TrendCast sur le port 8501](http://localhost:8501). Le script de préparation télécharge une seule fois le ZIP public vérifié et le garde sous `shared_data/dashboard/`, ignoré par Git. Sur un poste hors connexion, utiliser `.\dashboard\prepare.ps1 -Archive 'C:\transfert\TrendCast_Hala_ML_Final_hala-j1-20261126-r2.zip'`. Une fois les dépendances et le ZIP présents, le mode historique fonctionne hors ligne. Le lancement direct équivalent depuis le dossier `dashboard` est `..\.venv\Scripts\python.exe -m streamlit run app.py --server.address 127.0.0.1 --server.port 8501`. Le thème local dépend de ce répertoire de lancement. [Release r2 et empreinte](https://github.com/Urgsalman/trendcast-big-data-platform/releases/tag/hala-ml-j1-20261126-r2)

## Lancer avec Docker

Depuis la racine, préparer le ZIP comme ci-dessus, puis lancer uniquement le dashboard. Le Compose dédié utilise un montage en lecture seule de `shared_data`. Pour cohabiter avec le serveur Python :

```powershell
$env:TRENDCAST_DASHBOARD_PORT = '8502'
docker compose -p trendcast-dashboard-validation -f dashboard/compose.yml up --build -d
docker compose -p trendcast-dashboard-validation -f dashboard/compose.yml ps
curl.exe --fail http://localhost:8502/_stcore/health
```

Le port hôte par défaut est 8501. Le service écoute sur 8501 dans le conteneur et le port hôte est lié au loopback. Les sondes Kafka, HDFS et Spark utilisent les noms des services du projet. Sur un cluster déjà présent, rattacher le conteneur dashboard à son réseau Docker existant après avoir identifié le réseau via `docker network ls`. Par exemple, avec les noms de services du dépôt, `docker network connect <réseau-existant-du-cluster> trendcast-dashboard-validation-dashboard-1`. Cette étape est facultative pour le replay. L’arrêt du seul service est possible avec `docker compose -p trendcast-dashboard-validation -f dashboard/compose.yml stop dashboard`.

## Provenance et lecture des graphiques

| Source effectivement utilisée | Périmètre | Vues concernées |
|---|---|---|
| `evaluation/reference.csv.gz` dans le ZIP r2 | 3 620 clés uniques, dont 2 520 externes et 1 100 rétrospectives. Labels, médiane commune, persistance et sorties figées des modèles par pli. | Historique descriptif limité aux dates évaluées, exploration des technologies, décisions de validation sous l’hypothèse tout J−1. Les prévisions viennent des colonnes sauvegardées. |
| `mesures/previsions-j1-2026-11-23.csv` | 20 sorties officielles, variables, modèle, route, date d’observation, rang, direction et labels. | Replay du 23 novembre. Ce fichier a priorité sur les lignes d’évaluation de la même date. |
| `mesures/comparaison-fenetres.csv`, `comparaison-retrospective.csv`, `repli-disponibilite.csv`, `direction-comparee.csv` | Modèles, fenêtres et scénarios explicitement identifiés. | Évaluation scientifique, métriques et comparaisons avec baselines. |
| `mesures/pages-et-segments.csv`, `avec-et-sans-pics.csv`, `alertes-pics.csv` | Erreurs par technologie, cohortes avec/sans pics et comptes d’alertes. | Analyse des limites et de la variabilité. |
| `manifest/part-00000`, métadonnées de stages, `verification/preuve-spark.json` | Panel, quatre features, paramètres effectifs, preuve de robustesse avec totaux du panel et exemples de décisions. | Identification des modèles, 20 J−1 dans le scénario principal, puis 10 J−1 / 5 J−2 / 5 abstentions dans le test spécifique. Seuls les quatre exemples détaillés de cette preuve sont proposés au replay de robustesse. |
| `analytics/ml/RESULTATS.md`, `RESULTATS_CANDIDAT_J1.md`, `features.py` | Tables de profilage Spark, snapshots HN et Trends du 20 et du 24 novembre 2026, anciens tests V1/V2, ablation, tuning, groupes de variables. | Tables lues par en-tête et groupes lus via l’AST Python. Les mesures structurées du ZIP ont la priorité là où elles existent. |

**Quatre quantités à lire séparément.** Les vues observées mesurent la popularité sur la période. `predicted_views` représente le volume prévu à J+1. La direction compare ce volume à la médiane admissible de J−28 à J−2, avec une bande stable fermée de ±10 %. Le classement utilise `(latest_views − médiane) / max(1,médiane)`, arrondi à 12 décimales, puis un rang dense décroissant par projet et date cible. Le filtrage d’une technologie conserve son rang global. Les points de la heatmap temporelle viennent des résultats archivés de la campagne de disponibilité simulée.

**Fiabilité.** Le test scientifique recalcule sur les trois fenêtres une MAE de 1 776,20 vues, une RMSE de 9 791,86, R² de 0,774, WAPE de 23,97 %, un gain MAE hebdomadaire de 27,84 %, F1 macro de 0,592 et P@5 statistique de 49,52 %. L’évaluation du jour du replay possède son propre effectif. Une valeur réelle manquante garde une erreur manquante. Chaque graphique prend son périmètre dans le sélecteur de campagne ou de date. L’onglet ML conserve les pics dans les résultats officiels.

## Architecture et maintenance

```text
dashboard/
├── app.py                       Navigation, filtres et chargement du mode
├── config.py                    Chemins, couleurs, release et empreinte
├── requirements.txt             Versions du runtime Python
├── prepare.ps1 / start.ps1       Préparation vérifiée et lancement Windows
├── Dockerfile / compose.yml      Service web isolé
├── .streamlit/config.toml        Thème et serveur
├── components/ui.py             Cartes, graphiques, tables, sélection, export CSV
├── data/
│   ├── repository.py            Lecture du ZIP, des tables historiques et du Parquet
│   ├── database_loader.py       Transaction de lecture du dernier panel
│   └── serving.sql              Contrat optionnel de restitution SQLite
├── services/
│   ├── analytics.py             Relecture des sorties, scores et agrégats de vue
│   └── monitoring.py            Métadonnées Kafka, JMX NameNode et API Spark
├── views/
│   ├── overview.py              Couverture, volume et synthèse du panel
│   ├── trends.py                Rang, heatmap, dispersion et directions
│   ├── exploration.py           Comparaison temporelle, distributions et pics
│   ├── predictions.py           Détail de décision, révélation et erreurs
│   ├── evaluation.py            Campagnes, features, tuning et diagnostics
│   ├── pipeline.py              Sources, qualité, chaîne de traitement et sondes
│   └── connected.py             Lecture périodique des dernières décisions
├── tests/
│   ├── test_dashboard.py        Formules, calendrier, rangs, contrat SQLite
│   ├── test_pages.py            Parcours Streamlit et états sans données
│   ├── browser_check.py         Navigation et interactions Edge, captures PNG
│   └── refresh_check.py         Polling et reconnexion sur une base temporaire
├── captures/
│   ├── 01-vue-ensemble.png
│   ├── 02-tendances.png
│   ├── 03-exploration.png
│   ├── 04-previsions.png
│   ├── 05-evaluation.png
│   └── 06-pipeline.png
├── README.md
└── DEMONSTRATION.md
```

**Flux de lecture.** Spark SQL et les traitements sous `analytics/` produisent en amont les résultats Gold. Spark ML ajuste et sauvegarde les modèles dans la livraison de Hala. Le dashboard ne lance aucun de ces jobs. `load_release` vérifie le SHA-256, ouvre les entrées en mémoire et contrôle les colonnes et clés requises. Streamlit met le résultat en cache selon le chemin et la date de modification du ZIP. Pandas manipule ces résultats bornés. `policy_history` relit les sorties archivées et dérive les colonnes de présentation selon le contrat de la politique. La comparaison utilise les labels disponibles a posteriori. Le bouton de révélation contrôle l’affichage et l’export des labels dans la page de replay.

**Exports Spark facultatifs.** Placer les quatre répertoires Parquet Gold dans `shared_data/gold/{ml_dataset,daily_metrics,hackernews_metrics,google_trends_metrics}`. Les chemins homonymes terminés en `.parquet` sont également acceptés. `shared_data/silver/{hackernews,google_trends}` peut recevoir les détails des sources. PyArrow projette les colonnes et filtre `ml_dataset` sur les titres du manifeste avant lecture. La limite par vue est de 100 000 lignes, le cache des exports expire après 60 s. Fournir un export Spark borné si cette limite est dépassée. En l’absence du Gold, la courbe observée est explicitement limitée aux fenêtres sauvegardées. Les types, chemins HDFS et commandes productrices sont détaillés dans le rapport d’audit.

**Filtres et drill-down.** Le panneau natif Streamlit se replie sur petit écran. `app.py` calcule les options à partir des dates réelles. L’intersection période, technologie, recherche, direction et route alimente les KPI, graphiques et CSV. Le graphique Plotly utilise le titre canonique dans `custom_data`. Son callback `apply_chart` copie les points sélectionnés dans `st.session_state`, puis Streamlit recalcule les vues compatibles. Les barres réagissent au clic. La dispersion accepte les outils rectangle et lasso de Plotly. Le donut possède un filtre de direction explicite. L’Exploration conserve les pages sélectionnées via son bouton de navigation. Les captures sont des vues initiales, les sections en dessous restent accessibles par défilement.

**Graphiques et exports.** `components/ui.chart` fixe marges, palette, axes et menu Plotly. L’icône appareil photo du menu exporte les figures en PNG. Chaque tableau possède un CSV encodé en UTF-8 avec BOM, limité aux lignes et colonnes affichées. Le tri par clic d’en-tête dans la grille est un tri de présentation. En Exploration, l’indice 100 est la moyenne des totaux disponibles pour la page et la granularité sélectionnées. Les sommes hebdomadaires ou mensuelles utilisent uniquement les jours présents. Le diagnostic de pics utilise le P95 des 28 jours antérieurs à l’intérieur de la sélection, avec au moins sept observations.

**Modifier la présentation.**

- Pour une couleur de série, modifier les constantes de `config.py`. Pour le fond global et la couleur des widgets, modifier aussi `.streamlit/config.toml`.
- Pour un graphique, intervenir dans la fonction `render` de sa page, choisir ses colonnes, leurs unités et la sélection compatible, puis passer la figure à `chart`.
- Pour un KPI, ajouter le calcul sur le DataFrame déjà filtré et son libellé dans l’appel à `kpis`.
- Pour un filtre, déclarer le widget sur les pages concernées dans `app.py` et appliquer son masque avant le rendu. Pour une page, ajouter le module dans `views/`, son libellé dans `config.PAGES` et son appel de navigation.
- Pour ajouter une campagne, conserver le couple protocole/population et comparer des prédictions portant sur les mêmes clés. Les tests sous `tests/` vérifient la séparation du replay et des trois fenêtres.

## Restitution connectée et monitoring

Le dépôt ne fournit pas de base de prédictions de Nadir. L’adaptateur proposé est SQLite, utilisable sur le poste de soutenance et indépendant des registres SQLite de collecte. Le producteur d’inférence pourra implémenter ce contrat ou remplacer la seule fonction `latest_panel` pour une autre base. `TRENDCAST_SERVING_DB` pointe par défaut sur `shared_data/serving.sqlite3`. Le lecteur ouvre la base avec `mode=ro`. Il ne la crée jamais.

Le producteur devra appliquer `data/serving.sql` à sa destination dédiée, écrire le panel entier dans une transaction et fournir des horodatages UTC ISO uniformes. La clé associe politique, date cible, instant de décision, projet et page. Une abstention porte un motif et un volume nul au sens SQL (`NULL`). `available_at` est la première disponibilité durable et `received_at` l’heure de publication du résultat. Le producteur renseigne `provenance` et assure l’immutabilité après publication. Ne jamais marquer une simulation historique comme `live`.

La transaction de lecture recherche le dernier panel par date cible et instant, compte les prédictions enregistrées, puis récupère uniquement les décisions du panel choisi. Les valeurs des clés sont liées comme paramètres SQL. Le filtre `provenance='live'` s’applique à toutes les lectures. Un fragment Streamlit relit la base toutes les 30, 60 ou 120 s. En cas de panne il affiche l’indisponibilité et réessaie à l’échéance suivante. La recette de reconnexion utilise une base temporaire, réservée au test. L’intégration complète attend une vraie décision issue du flux de Nadir.

La page pipeline sonde le NameNode via JMX et sa configuration, le Master via `/json/`, et le broker via métadonnées Kafka sans souscription ni commit d’offsets. Les sondes sont cachées pendant 30 s. Les variables `TRENDCAST_NAMENODE_HTTP`, `TRENDCAST_SPARK_HTTP`, `TRENDCAST_KAFKA`, `TRENDCAST_RELEASE_ZIP`, `TRENDCAST_GOLD` et `TRENDCAST_SILVER` sont configurables. Un batch, une ingestion ou une inférence sans journal d’exploitation accessible reçoit « Non disponible ».

## Reproduire les contrôles

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s dashboard/tests -v
.\.venv\Scripts\python.exe -m pip install playwright==1.56.0
.\.venv\Scripts\python.exe dashboard/tests/browser_check.py
.\.venv\Scripts\python.exe dashboard/tests/refresh_check.py
```

Le premier test navigateur utilise Edge installé et le serveur local déjà lancé. Le second démarre sa propre instance temporaire et exerce le polling à cadence réelle. Pour vérifier le conteneur, définir `$env:TRENDCAST_URL='http://127.0.0.1:8502'` avant le test navigateur. Le parcours de cinq minutes est dans [DEMONSTRATION.md](DEMONSTRATION.md).

## Recette du 17 décembre 2026

| Vérification | Résultat observé |
|---|---|
| Tests unitaires, scientifiques et Streamlit | 7 tests réussis. Alignement calendaire, MAE/RMSE, F1, rang, P@5, gain hebdomadaire, données manquantes, abstentions, campagnes, sources et persistance des filtres vérifiés. |
| Edge et Playwright | Six pages ouvertes. Clic sur une barre et sélection de plusieurs points par rectangle, propagation des filtres, drill-down, réinitialisation et révélation testés. Export CSV et téléchargement PNG déclenchés. Aucun débordement horizontal du document à 390 px. |
| Docker | Image construite et démarrée sous le projet Compose isolé `trendcast-dashboard-validation`. Réponse `ok` du point de santé sur 8502 et parcours navigateur exécuté sur ce port. |
| Mise à jour connectée | Serveur temporaire et base de test. L’interface a reconnu une base devenue disponible, lu une seconde ligne au rafraîchissement suivant, affiché l’interruption puis retrouvé le même nombre de lignes après reconnexion. |
| Contrôles hors périmètre accessible | Aucun volume TrendCast ni conteneur du cluster étudiant trouvé dans Docker Desktop. Export Gold complet, sink d’inférence de Nadir et premier reçu durable réel indisponibles. Le test connecté sur base temporaire est distinct d’une recette Kafka → écran. |

**Git.** Branche `feature/trendcast-dashboard`, créée depuis `e4aa212b28ad42fdf110de8a8a18d2fa93171ec4`, tête de la release ML qui inclut déjà les composants d’ingestion et de stockage. Les commits de présentation propres à `integration/pre-presentation` restent sur leur branche. Les nouveaux fichiers applicatifs sont regroupés sous `dashboard/`. Le rapport d’audit local est exclu de cette livraison.
