# Brique 2 - Traitement batch avec Spark (Sujet A)
# Lancement : docker exec labo python /travail/brique2_batch/batch_ventes.py

import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

parser = argparse.ArgumentParser()
# copie locale recuperee depuis HDFS en brique 1
parser.add_argument("--entree", default="/donnees/copie_hdfs/commandes_historique.csv")
# les resultats sont gardes dans HDFS, puis envoyes dans MongoDB en brique 5
parser.add_argument("--sortie", default="hdfs://hadoop:9000/projet/ecommerce/resultats")
args = parser.parse_args()

spark = SparkSession.builder.appName("batch_ventes").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

commandes = spark.read.csv(args.entree, header=True, inferSchema=True)
print("commandes lues :", commandes.count())

# montant de chaque commande
commandes = commandes.withColumn("montant", F.col("quantite") * F.col("prix_unitaire"))

# (a) chiffre d'affaires et nombre de commandes par categorie
ca_categorie = (
    commandes.groupBy("categorie")
    .agg(
        F.round(F.sum("montant"), 2).alias("chiffre_affaires"),
        F.count("*").alias("nb_commandes"),
    )
    .orderBy(F.desc("chiffre_affaires"))
)
print("Chiffre d'affaires par categorie :")
ca_categorie.show()

# (b) les 5 produits les plus vendus en quantite
top_produits = (
    commandes.groupBy("produit", "categorie")
    .agg(F.sum("quantite").alias("quantite_vendue"))
    .orderBy(F.desc("quantite_vendue"))
    .limit(5)
)
print("Top 5 des produits les plus vendus :")
top_produits.show(truncate=False)

# (c) chiffre d'affaires par pays
ca_pays = (
    commandes.groupBy("pays")
    .agg(F.round(F.sum("montant"), 2).alias("chiffre_affaires"))
    .orderBy(F.desc("chiffre_affaires"))
)
print("Chiffre d'affaires par pays :")
ca_pays.show()

ca_categorie.write.mode("overwrite").parquet(args.sortie + "/ca_par_categorie")
top_produits.write.mode("overwrite").parquet(args.sortie + "/top5_produits")
ca_pays.write.mode("overwrite").parquet(args.sortie + "/ca_par_pays")
print("resultats enregistres dans", args.sortie)

spark.stop()