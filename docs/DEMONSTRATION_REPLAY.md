# Démonstration — pipeline exécuté

1. Ouvrir le dashboard historique et expliquer les résultats scientifiques existants.
2. Présenter la période, le manifeste et la provenance vérifiée de l'export Gold.
3. Ouvrir Streaming Replay et lancer le producteur selon HOT_PATH_REPLAY.md.
4. Montrer les offsets publiés, les logs Spark et l'apparition d'un panel complet.
5. Comparer les routes et le classement relatif aux volumes prévus.
6. Arrêter seulement replay-consumer puis le redémarrer avec le même checkpoint.
7. Vérifier les identités et comptes de décisions avant/après reprise.

Le flux, les deux scénarios, la persistance, la parité batch/streaming et la reprise ont été exécutés. Les preuves sont dans `shared_data/replay/evidence/` et les résultats dans `HOT_PATH_REPLAY.md`. Une source historique est compatible avec une inférence exécutée en streaming ; elle ne représente pas une collecte API actuelle.

Lancer ` .\streaming\demo.ps1 -Scenario normal`, puis la variante `-Scenario robustness`, avec le cluster et les modèles déjà prêts. Ouvrir http://localhost:8502 et choisir **Streaming Replay**. Le sélecteur de session permet de distinguer les deux expériences. Présenter les volumes et le classement relatif, puis les routes 10/5/5. La première inférence peut prendre plusieurs dizaines de secondes ; lancer le producteur pendant la présentation des résultats historiques.

Pour la reprise, utiliser les commandes `stop replay-consumer` et `start replay-consumer` de la documentation, sans supprimer le checkpoint. La recette a republié 604 messages sans augmenter les six décisions déjà figées. Les latences mesurées incluent la file d'attente et le démarrage ; ne pas annoncer une latence de cinq secondes au motif que le polling du dashboard est de cinq secondes.

## Parcours court de 3 à 5 minutes

Avant la présentation : images déjà construites, modèles installés, dashboard Docker démarré et recette complète exécutée. Éviter de télécharger des dépendances devant le jury.

- 0:00–0:40 : montrer le dashboard historique et la provenance des 1 100 observations.
- 0:40–1:20 : lancer `.\streaming\demo.ps1 -Scenario both -SkipValidation`, expliquer Kafka et l'horloge simulée pendant la préparation.
- 1:20–2:30 : sélectionner la nouvelle session, observer la progression, les prévisions et le Top 5. Les mesures chaudes récentes sont de 8 à 18 secondes par décision, sans garantie de délai fixe.
- 2:30–3:30 : montrer la session de robustesse, les routes 10/5/5 et les abstentions ; distinguer volume et Trend Score.
- 3:30–4:30 : arrêter puis redémarrer uniquement le consommateur, montrer le checkpoint et les comptes persistés. Présenter les preuves enregistrées de non-duplication et de parité.
- 4:30–5:00 : montrer la séparation dates historiques/heures réelles, l'export et la conformité aux exigences.

La première préparation du script prend plus longtemps qu'un replay seul. Pour une contrainte stricte de trois minutes, préparer l'infrastructure et le batch avant le passage, puis utiliser directement la commande du producteur documentée dans le guide technique.
