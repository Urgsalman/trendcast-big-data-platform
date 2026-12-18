# Voie chaude TrendCast — intégration exécutée

Branche de livraison `feature/hot-path-replay`, départ `ca0ce01`. Le dashboard historique est préservé. Les données et preuves d'exécution locales restent hors du dépôt.

## Données réelles retrouvées

Le dashboard utilise les labels observés `target` de `evaluation/reference.csv.gz` dans la release ML r2. `streaming/prepare_observations.py` extrait uniquement les quatre colonnes nécessaires, jamais les prévisions. Le segment rétrospectif fournit 1 100 observations, 20 technologies et 55 jours consécutifs, du 30 septembre au 23 novembre 2026. Aucun doublon, aucune valeur manquante et correspondance exacte avec le manifeste. Ce sous-ensemble suffit ; ce n'est pas le Gold complet de 462 056 observations.

Sorties locales ignorées par Git : `shared_data/replay/observations.csv`, `manifest.json`, `provenance.json`. SHA256 CSV : `6583ca6c853b9b101f90197985666018d66c0b1befd6ca361a472ba319725de8`. Archive ML : `e653e3ace8c4bc040190873ea3078a41011691e584d64f1915f70177017bd609`.

La première décision disposant de 28 jours complets peut être datée du 28 octobre. La recette exécutée utilise les décisions du 18 au 20 novembre 2026. Cette période n'est pas une validation scientifique indépendante.

## Architecture réellement exécutée

Observations réelles → producteur Python → Kafka `trendcast.events.replay`, partition 0 → Spark Structured Streaming sur `spark://spark-master:7077`, deux Workers → `WikimediaCandidate.evaluate` → SQLite → Streamlit sur http://localhost:8502.

Le cluster existant est réutilisé. L'interface du Master est exposée sur http://localhost:18080 dans l'overlay, car Windows refuse le port 8080. HDFS et Kafka sont sains. Les pipelines ont été installés avec validation d'intégrité ; 12 blocs du paquet sont répliqués deux fois. Les logs montrent deux exécuteurs enregistrés et le chargement du modèle `hala-j1-20261126-v1`.

## Résultats mesurés

| Contrôle | Résultat réel |
|---|---|
| Session normale | 600 observations uniques, 3 décisions, 60 prévisions J−1 |
| Session robustesse | 585 observations uniques, 3 décisions, 30 J−1, 15 J−2, 15 abstentions |
| Parité batch/streaming | 6 décisions comparées ; tolérances absolue 1e−8, relative 1e−10 |
| Reprise | Arrêt réel puis redémarrage du consommateur avec le même checkpoint |
| Doublons | 604 messages republiés ; toujours 6 décisions et 120 lignes de prédiction |
| Offsets | 0–603, 604–1192, puis 1193–1796 après reprise |
| Indicateurs batch | 20 lignes Spark SQL, 1 100 observations, 7 955 507 vues |
| Labels admissibles | 30 comparaisons réel/prédit accessibles après avancée logique |
| Tests unitaires | 4 tests replay/SQLite et 7 tests historiques réussis |
| Navigateur replay | Page réelle, CSV et capture vérifiés avec Edge |

Latence publication du marqueur → persistance : normale 99,629–101,273 s (moyenne 100,548 s), robustesse 49,771–55,120 s (moyenne 52,736 s). Ces mesures incluent l'attente au démarrage du consommateur et la file Kafka ; elles ne constituent pas une garantie de performance. Durées des deux premiers micro-batches : 27,267 s et 45,200 s.

Preuves locales sous `shared_data/replay/` : `producer-normal.log`, `producer-robustness.log`, `producer-duplicate.log`, `batch-export.log`, `parity.log`, `evidence/streaming.log`, `evidence/sql-results.json`, `evidence/streaming-replay.png`, `evidence/dashboard-export.csv`. Sous Windows PowerShell 5, les redirections de stderr peuvent produire un statut PowerShell trompeur ; les jobs batch et parité ont terminé avec `SparkContext exitCode 0`, résultats SQL et assertion de parité vérifiés.

## Rôle des composants

| Fichier / fonction | Rôle et raison |
|---|---|
| `prepare_observations.py::main` | Vérifie l'archive, extrait les labels réels et contrôle la couverture |
| `replay_clock.py::plan` | Horloge déterministe, préchauffage 28 jours, disponibilités simulées et marqueurs |
| `ingestion/replay_producer.py::main` | Accusés Kafka, partition unique, journaux des offsets, configuration de session |
| `replay_consumer.py::main/consume` | Source Kafka réelle, modèle chargé une fois, micro-batches ordonnés et historique durable |
| `analytics/ml/candidate.py::WikimediaCandidate.evaluate` | Politique scientifique existante : features, routes, abstentions, direction et rang |
| `store.py::register` | Configuration de session immuable ; une modification exige un autre identifiant |
| `store.py::persist_predictions` | Panel JSON et lignes relationnelles dans la même transaction |
| `batch_export.py::main` | Agrégats Spark SQL distribués issus de l'export HDFS vérifié |
| `verify_parity.py::main` | Compare les sorties figées au calcul batch sur les mêmes entrées admissibles |
| `dashboard/views/streaming_replay.py::render` | Lecture seule, rafraîchissement 2/5/10 s, filtres et sélection du scatter |

La voie froide fournit des observations historiques vérifiées et des agrégats. La voie chaude calcule de nouvelles inférences pendant la consommation Kafka. Le temps des observations est historique ; les publications, traitements et écritures ont réellement lieu maintenant.

Kafka conserve l'ordre dans une partition. Les offsets identifient le transport ; les identités déterministes dédupliquent les répétitions métier. Un marqueur ne déclenche le calcul qu'après persistance du nombre attendu d'observations admissibles. La coupure est strictement `available_at < prediction_timestamp`. Le candidat exclut aussi les observations trop récentes. Les routes utilisent J−1 puis J−2, sinon abstention ; aucune règle scientifique n'a été modifiée.

SQLite est locale, avec un seul écrivain et des lecteurs concurrents : WAL, délai de verrouillage 60 s, rollback atomique testé. Les tables sont `sessions`, `receipts`, `observations`, `decisions`, `predictions`, `batches`, `technical_metrics`, `batch_indicators` et la vue `comparisons`. Les comparaisons excluent les labels indisponibles au jour logique sélectionné ; aucune prévision figée n'est modifiée. Streamlit ne déclenche aucune inférence.

## Reproduction PowerShell

Depuis la racine, après préparation de la venv du dashboard :

```powershell
.\.venv\Scripts\python.exe -m streaming.prepare_observations
docker compose build spark-master namenode
docker compose -f docker-compose.yml -f streaming/compose.yml up -d kafka namenode datanode-1 datanode-2 hdfs-init spark-master spark-worker-1 spark-worker-2
# Attendre les healthchecks HDFS et les deux Workers.
.\analytics\ml\install_final_model.ps1 -ArchivePath .\shared_data\dashboard\TrendCast_Hala_ML_Final_hala-j1-20261126-r2.zip
.\streaming\demo.ps1 -Scenario normal
.\streaming\demo.ps1 -Scenario robustness
```

Le script d'installation exige le fichier compagnon `.sha256` correspondant à l'empreinte vérifiée ci-dessus. Le script de démonstration attribue un nouvel identifiant par défaut. Réutiliser un identifiant uniquement pour une republication strictement identique.

```powershell
docker compose -f docker-compose.yml -f streaming/compose.yml stop replay-consumer
docker compose -f docker-compose.yml -f streaming/compose.yml start replay-consumer
.\.venv\Scripts\python.exe -m unittest discover -s streaming/tests -v
.\.venv\Scripts\python.exe -m unittest discover -s dashboard/tests -v
.\.venv\Scripts\python.exe dashboard/tests/replay_check.py
```

Ne supprimer ni base, ni volume, ni checkpoint. Le checkpoint indépendant est `/trendcast/replay/checkpoints/hot-path-v1`. L'export est archivé sous `/trendcast/replay/inputs/6583ca6c853b9b10/observations.csv`, sans toucher au Gold officiel.

## Limites restant à valider ou compléter

Le pipeline central est exécuté et sa parité/reprise sont prouvées. La recette automatisée des événements exactement à la coupure et futurs reste à étendre au transport Kafka ; le candidat conserve ses filtres temporels existants. Le rafraîchissement périodique est implémenté, mais le test navigateur ne mesure pas encore automatiquement le délai d'apparition d'une nouvelle décision. La progression ne possède pas encore de statut final explicite de session, et tous les graphiques optionnels du cahier des charges ne sont pas présents. Le script de démonstration suppose les modèles installés ; il n'automatise pas encore l'import batch et la recette de parité.

Message de commit proposé : `feat(replay): integrate verified historical Kafka replay with distributed inference and SQLite serving`.

## Finalisation BI et mesures complémentaires — 18 décembre 2026

La page Streaming Replay reprend les cartes KPI et les panneaux Plotly du dashboard historique : filtres latéraux, couverture, état, progression, radar, donuts routes/directions, dispersion sélectionnable, volumes, comparaison temporelle, export et courbe des latences. Les états sont testés : en attente, en cours, terminée, interrompue (heartbeat absent depuis 30 s) et en erreur. Une ancienne session complète ne redevient pas active. Les états ne sont pas un contrôle instantané de chaque service Docker.

Les tests Kafka ont validé l'exclusion des observations disponibles exactement à la coupure, après la coupure et des observations futures, ainsi que l'isolation des sessions. Seuls des volumes observés ont été utilisés, avec des disponibilités explicitement simulées. Preuve : `shared_data/replay/evidence/boundary-tests.json`.

Le test d'arrivée réelle a observé une décision en base à `07:26:38.219269 UTC`, puis le radar dans Edge à `07:26:40.176732 UTC` : **1,957 seconde**, polling configuré à 5 s, sans rechargement. Cette mesure inclut le temps d'observation du test et ne constitue pas une garantie. Preuve : `evidence/dashboard-refresh.json`. Une capture complète après rendu est dans `evidence/streaming-replay.png` ; la capture `final-streaming-replay.png` prise au premier affichage du radar représente un rendu encore en cours et ne doit pas être utilisée comme capture finale de soutenance.

### Latence : causes, mesures et limites

| Campagne | Publication du marqueur → persistance |
|---|---|
| Première campagne normale, démarrage inclus | moyenne 100,548 s |
| Première campagne robustesse, file d'attente incluse | moyenne 52,736 s |
| Consommateur initialisé, 3 décisions espacées de 12 s | 28,107 / 22,419 / 13,958 s ; moyenne 21,495 s |
| Commits d'observations regroupés avant barrière | 18,334 / 15,007 / 8,454 s ; moyenne 13,931 s |

Les campagnes ne sont pas un benchmark contrôlé : charge concurrente, caches JVM et état de la file diffèrent. On ne peut pas attribuer la totalité de l'écart à une seule optimisation. Les améliorations ne touchent ni modèles ni features : quatre partitions de shuffle adaptées au panel de 20 technologies, et un commit d'observations par groupe avant chaque marqueur au lieu d'un commit par observation. Un micro-batch sans marqueur valide son historique à la sortie de transaction. Une interruption avant commit est rejouée depuis Kafka ; une décision n'est jamais calculée avant durabilité de ses entrées.

Après regroupement : attente avant traitement 4,451–9,012 s ; préparation de l'historique 0,051–0,058 s ; construction du plan Spark 1,903–3,392 s ; exécution distribuée 2,049–5,873 s ; écriture/commit SQLite 0,015–0,016 s. `queue_seconds` inclut attente Kafka, déclenchement du micro-batch et traitement des observations précédentes. Ce n'est pas une mesure isolée de résidence dans le broker. Le Feature Engineering et l'inférence sont exécutés dans un même plan Spark : leurs durées ne sont pas séparables avec cette instrumentation. La première campagne n'avait pas ces compteurs ; aucune décomposition rétroactive n'est inventée.

Les colonnes détaillées sont dans `decision_timings`, les preuves dans `evidence/warm-latency.json` et `evidence/grouped-latency.json`. Le timestamp `persisted_at` du panel est émis juste avant les écritures atomiques ; la durée du commit est enregistrée séparément. La latence du dashboard est donc une approximation à quelques millisecondes près du commit final.

### Tests et exploitation

Neuf tests unitaires/Streamlit passent ; le parcours Edge historique complet passe (six pages, sélections, drill-down, exports, mobile). Les contrôles Ruff sont valides. La parité a été revalidée sur 18 décisions après ajustement du shuffle. La recette ciblée des commits regroupés est consignée dans `parity-grouped.log`.

Les tests de lecture utilisent désormais `streaming/test_db.py` pour interroger SQLite depuis Linux. L'ouverture concurrente du fichier WAL par Python Windows et Linux avait provoqué une erreur d'accès : la reprise depuis checkpoint a récupéré les événements conservés. Ne pas utiliser un client SQLite Windows sur cette base pendant l'écriture Docker.

`streaming/demo.ps1` inclut préparation des observations, vérification des Workers, installation vérifiée des modèles, export HDFS isolé, calcul batch, attente du consommateur initialisé, scénarios, attente des décisions et parité. `-SkipValidation` évite la longue recette batch pendant la présentation ; l'exécuter seulement après une validation complète préalable. Le script assemblé a été vérifié syntaxiquement ; ses étapes ont été exécutées individuellement, mais son enchaînement complet n'a pas encore été recetté en une seule invocation. Les premières constructions d'images et téléchargements doivent être terminés avant la soutenance.

Tableau de conformité : [CONFORMITE_SOUTENANCE.md](CONFORMITE_SOUTENANCE.md). Aucune modification des règles scientifiques.

Validation finale des commits regroupés : `parity-grouped.log` rapporte trois décisions identiques au moteur batch dans les tolérances annoncées. Le consommateur a ensuite été redémarré avec son checkpoint existant.
