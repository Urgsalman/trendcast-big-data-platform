# Conformité de la voie chaude

Les preuves ci-dessous concernent une démonstration historique, pas une collecte API actuelle ni une nouvelle validation scientifique indépendante.

| Exigence | Réalisation et preuve | État |
|---|---|---|
| Ingestion Kafka | Producteur réel, topic isolé, partition 0, offsets journalisés | Validé |
| Archivage distribué | Export vérifié sous `/trendcast/replay/inputs/6583ca6c853b9b10/observations.csv`, réplication 2 | Validé pour l'export ; pas de nouvelle recette complète Bronze/Silver/Gold |
| Analyse historique Spark | 20 agrégats Spark SQL, 1 100 observations, 7 955 507 vues dans SQLite | Validé |
| Modèles entraînés et sauvegardés | Release r2 existante, empreintes vérifiées et pipelines HDFS chargés | Réutilisé, sans réentraînement |
| Structured Streaming depuis Kafka | Source Kafka et `foreachBatch` sur deux Workers | Validé |
| Inférence pendant le streaming | Panels calculés par `WikimediaCandidate.evaluate` | Validé |
| Contrat temporel | Tests Kafka à la coupure, après la coupure et observation future | Validé ; `boundary-tests.json` |
| Restitution batch et prédictions | Tables relationnelles SQLite et panels atomiques | Validé |
| Checkpoints et reprise | Reprise puis 604 messages republiés sans nouvelles décisions | Validé ; recette initiale |
| Isolation des sessions | Identifiants distincts, configuration immuable, tests Kafka | Validé |
| Mesure du délai | Timestamps réels et durées monotones, détail par décision | Validé ; voir mesures chaudes |
| Actualisation du dashboard | Apparition sans rechargement après 1,957 s, polling 5 s | Validé sur une arrivée mesurée |
| Interface BI | KPI, statuts, radar, filtres latéraux, sélections, exports et graphiques | Implémenté ; capture et recette navigateur |
| Reproductibilité Docker | Cluster existant et overlay, scripts PowerShell | Composants exécutés ; script complet à recetter |

Les observations viennent exclusivement des labels `target` du segment rétrospectif de la release vérifiée : 20 pages × 55 jours, sans données fabriquées. Les prévisions archivées n'alimentent pas le producteur.

Les états de session sont déduits des décisions attendues, du heartbeat du consommateur et des erreurs enregistrées. Une absence de heartbeat de plus de 30 secondes indique une interruption présumée du consommateur ; elle ne prouve pas à elle seule la cause de l'interruption. Une session complète reste terminée.

Les lectures de tests sont exécutées dans le conteneur Linux. Éviter l'ouverture simultanée du même fichier WAL par Python Windows et les conteneurs : la recette a rencontré une erreur d'accès dans cette situation. SQLite reste une base locale à un écrivain.
