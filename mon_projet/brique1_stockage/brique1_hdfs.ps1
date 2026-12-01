# Brique 1 - Stockage HDFS (Sujet A)
# Lancer depuis la racine du projet, apres docker compose up -d

# creation du dossier et depot du fichier historique
docker exec hadoop hdfs dfs -mkdir -p /projet/ecommerce
docker exec hadoop hdfs dfs -put -f /donnees/commandes_historique.csv /projet/ecommerce/

# verification : taille, nombre de blocs, replication
docker exec hadoop hdfs dfs -ls -h /projet/ecommerce
docker exec hadoop hdfs fsck /projet/ecommerce/commandes_historique.csv -files -blocks

# copie locale pour Spark (brique 2)
docker exec hadoop mkdir -p /donnees/copie_hdfs
docker exec hadoop hdfs dfs -get -f /projet/ecommerce/commandes_historique.csv /donnees/copie_hdfs/
docker exec labo ls -lh /donnees/copie_hdfs