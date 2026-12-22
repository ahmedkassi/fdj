# Participations aux tirages

Ce service reçoit les participations via Kafka, les stocke dans MongoDB et expose une API REST. Le volume cible est de **5 000 000 participations par jour**, avec des pics à **1 000 événements/seconde**.

## Choix d’architecture
- **Débit** — Le consommateur traite jusqu’à 100 événements par batch. Les insertions MongoDB non ordonnées permettent de poursuivre le batch malgré une erreur individuelle.
- **Filtrage** — L’application exclut les messages dont le contenu est `null` avant toute tentative d’insertion dans MongoDB. Le consommateur les rejette individuellement (`nack`) sans bloquer le traitement des messages valides du batch.
- **Livraison At Least Once** — La clé unique MongoDB est `participationId` pour empêcher les doublons. 
- **Gestion des erreurs** — le consommateur acquitte les succès et dirige les rejets individuels vers la queue `participations-dlq`.
- **Indexation** — Deux index composés accélèrent l’accès à l’historique d’un joueur et aux gagnants d’un tirage.

## Tester depuis la racine du projet

**Prérequis** : Java 25 , Maven, Docker avec Compose v2.

Pour tester l’API REST, lancer `./scripts/demo.sh` sous Bash ou `.\scripts\demo.ps1` sous PowerShell. La démo charge quatre participations et affiche les liens à ouvrir dans le navigateur. Appuyer sur `Ctrl+C` pour arrêter la démo.

Pour mesurer le débit d’ingestion, lancer `./scripts/ingestion-performance.sh` sous Bash ou `.\scripts\ingestion-performance.ps1` sous PowerShell. Le script précharge 100 000 événements par défaut. Passer un autre nombre en premier argument pour modifier le volume.

`Par exemple pour tester l'ingestion de 10000 tirages : ./scripts/ingestion-performance.sh 10000 `


Le script vérifie le nombre de documents et l’offset Kafka, puis mesure le débit du premier lot reçu au dernier lot terminé.

