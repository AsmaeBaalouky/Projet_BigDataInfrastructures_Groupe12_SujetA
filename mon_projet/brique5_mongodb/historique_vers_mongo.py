# Brique 5 - Ecriture des resultats du batch (brique 2) dans MongoDB (Sujet A)
# Lancement : docker exec labo python /travail/brique5_mongodb/historique_vers_mongo.py

import argparse
from pyspark.sql import SparkSession
from pymongo import MongoClient

parser = argparse.ArgumentParser()
parser.add_argument("--entree", default="hdfs://hadoop:9000/projet/ecommerce/resultats")
parser.add_argument("--uri", default="mongodb://mongo:27017")
parser.add_argument("--base", default="ecommerce")
args = parser.parse_args()

spark = SparkSession.builder.appName("historique_vers_mongo").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# un document par ligne de resultat, avec un champ "type" pour savoir d'ou il vient
documents = []
for resultat in ["ca_par_categorie", "top5_produits", "ca_par_pays"]:
    for ligne in spark.read.parquet(args.entree + "/" + resultat).collect():
        doc = ligne.asDict()
        doc["type"] = resultat
        documents.append(doc)
spark.stop()

collection = MongoClient(args.uri)[args.base].ventes_historique
collection.drop()
collection.insert_many(documents)
print(collection.count_documents({}), "documents ecrits dans", args.base + ".ventes_historique")