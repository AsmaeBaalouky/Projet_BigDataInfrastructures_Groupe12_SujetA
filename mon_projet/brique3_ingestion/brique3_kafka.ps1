# Brique 3 - Ingestion avec Kafka (Sujet A)
# Lancer depuis la racine du projet, apres docker compose up -d

# creation du topic avec 3 partitions (a faire avant de lancer le producteur)
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic commandes_live --partitions 3 --replication-factor 1 --bootstrap-server kafka:9092
docker exec kafka /opt/kafka/bin/kafka-topics.sh --describe --topic commandes_live --bootstrap-server kafka:9092

# publication du flux (environ 10 messages par seconde)
# sans --duree le producteur tourne sans fin : Ctrl+C pour l'arreter
docker exec labo python /scripts/producteur.py --sujet A --duree 60

# verification de la reception, dans une deuxieme fenetre
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic commandes_live --max-messages 10