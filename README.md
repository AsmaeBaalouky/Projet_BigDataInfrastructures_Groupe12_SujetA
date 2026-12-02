# Projet final Big Data Infrastructures : Groupe 12, Sujet A

Membres du groupe : Asmae Baalouky, Samir Mounaddam

## Question à laquelle le pipeline répond

Quelles catégories de produits génèrent le plus de chiffre d'affaires, sur l'historique des commandes et en direct, minute par minute ?

## Organisation du dossier

| Dossier | Contenu |
|---|---|
| brique1_stockage | `brique1_hdfs.ps1` : dépôt dans HDFS, vérification et copie locale |
| brique2_batch | `batch_ventes.py` : analyse de l'historique avec Spark |
| brique3_ingestion | `brique3_kafka.ps1` : création du topic et publication du flux |
| brique4_streaming | `streaming_ventes.py` : agrégats par fenêtre de 1 minute, écriture dans MongoDB |
| brique5_mongodb | `historique_vers_mongo.py` et `requetes_mongo.py` : résultats et requêtes MongoDB |
| brique6_ml_bonus | programme MLlib (facultatif) |

## Ordre de lancement

Toutes les commandes se lancent dans PowerShell, depuis la racine du projet.

1. Démarrer les services et vérifier l'environnement :
   ```
   docker compose up -d --build
   docker exec labo python /scripts/verifier_environnement.py
   ```
2. Brique 1, stockage HDFS :
   ```
   powershell -ExecutionPolicy Bypass -File mon_projet\brique1_stockage\brique1_hdfs.ps1
   ```
3. Brique 2, traitement batch :
   ```
   docker exec labo python /travail/brique2_batch/batch_ventes.py
   ```
4. Brique 3, création du topic (à refaire après chaque `docker compose down`, car Kafka n'a pas de volume) :
   ```
   docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic commandes_live --partitions 3 --replication-factor 1 --bootstrap-server kafka:9092
   ```
5. Brique 4, streaming. Dans une première fenêtre, lancer le job **avant** le producteur :
   ```
   docker exec labo python /travail/brique4_streaming/streaming_ventes.py
   ```
   Dans une deuxième fenêtre, publier le flux pendant 4 minutes :
   ```
   docker exec labo python /scripts/producteur.py --sujet A --duree 240
   ```
   Quand le producteur affiche « termine », arrêter le streaming avec Ctrl+C.
6. Brique 5, résultats dans MongoDB et requêtes :
   ```
   docker exec labo python /travail/brique5_mongodb/historique_vers_mongo.py
   docker exec labo python /travail/brique5_mongodb/requetes_mongo.py
   ```

Pour arrêter : `docker compose down` (ne jamais utiliser `-v`, qui efface HDFS et MongoDB).

## Noms utilisés

- Dossier HDFS : `/projet/ecommerce` (résultats du batch dans `/projet/ecommerce/resultats`)
- Topic Kafka : `commandes_live` (3 partitions)
- Base MongoDB : `ecommerce`
- Collections MongoDB : `ventes_historique` et `ventes_live`

## Résultats obtenus

- Historique : 20 000 commandes. La Mode réalise le plus gros chiffre d'affaires (579 168 €), devant l'Informatique et la Maison. La France représente la majorité du chiffre d'affaires.
- Produits les plus vendus : T-shirt, Roman, Jean, Lampe, Baskets.
- En direct : 45 fenêtres d'une minute enregistrées dans `ventes_live`. Le classement des catégories est le même que sur l'historique.

Le détail est présenté dans le rapport.

## Limites et améliorations possibles

- Un seul nœud HDFS : réplication à 1, donc aucune tolérance aux pannes.
- Un seul broker Kafka sans volume : les 3 partitions ne sont pas répliquées et le topic est perdu à l'arrêt des services.
- La première et la dernière fenêtre du flux sont incomplètes, car le flux commence et s'arrête au milieu d'une minute.
- Le flux est simulé par le producteur fourni.