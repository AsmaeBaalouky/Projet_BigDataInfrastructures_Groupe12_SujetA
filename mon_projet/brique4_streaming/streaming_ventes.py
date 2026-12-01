# Brique 4 - Streaming avec Spark Structured Streaming (Sujet A)
# Lit le topic commandes_live, calcule par categorie et par fenetre de 1 minute
# le nombre de commandes et le chiffre d'affaires, puis ecrit dans MongoDB (brique 5).
# Lancement : docker exec labo python /travail/brique4_streaming/streaming_ventes.py
# (a lancer AVANT le producteur, puis laisser tourner plusieurs minutes)

import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType
from pymongo import MongoClient, UpdateOne

parser = argparse.ArgumentParser()
parser.add_argument("--broker", default="kafka:9092")
parser.add_argument("--topic", default="commandes_live")
parser.add_argument("--uri", default="mongodb://mongo:27017")
parser.add_argument("--base", default="ecommerce")
parser.add_argument("--checkpoint", default="/tmp/checkpoint_ventes")
args = parser.parse_args()

spark = (
    SparkSession.builder.appName("streaming_ventes")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "3")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# schema explicite des messages JSON du producteur
schema = StructType([
    StructField("commande_id", StringType()),
    StructField("produit", StringType()),
    StructField("categorie", StringType()),
    StructField("quantite", IntegerType()),
    StructField("montant", DoubleType()),
    StructField("horodatage", StringType()),
])

flux = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", args.broker)
    .option("subscribe", args.topic)
    .option("startingOffsets", "latest")
    .load()
)

# decodage du JSON et conversion de l'horodatage en timestamp
commandes = (
    flux.select(F.from_json(F.col("value").cast("string"), schema).alias("c"))
    .select("c.*")
    .withColumn("horodatage", F.to_timestamp("horodatage"))
)

# agregats par categorie et par fenetre fixe de 1 minute
ventes = (
    commandes.withWatermark("horodatage", "2 minutes")
    .groupBy(F.window("horodatage", "1 minute"), "categorie")
    .agg(
        F.count("*").alias("nb_commandes"),
        F.round(F.sum("montant"), 2).alias("ca_total"),
    )
    .select(
        F.col("window.start").alias("debut"),
        F.col("window.end").alias("fin"),
        "categorie",
        "nb_commandes",
        "ca_total",
    )
)


# ecriture dans MongoDB : upsert sur (debut, categorie) pour eviter les doublons
# quand une fenetre est mise a jour d'un lot a l'autre
def ecrire_ventes(lot, numero):
    lignes = [r.asDict() for r in lot.collect()]
    if not lignes:
        return
    operations = [
        UpdateOne({"debut": l["debut"], "categorie": l["categorie"]}, {"$set": l}, upsert=True)
        for l in lignes
    ]
    MongoClient(args.uri)[args.base].ventes_live.bulk_write(operations)
    print("lot", numero, ":", len(lignes), "fenetre(s) ecrite(s) dans ventes_live")
    lot.orderBy("debut", "categorie").show(truncate=False)


requete = (
    ventes.writeStream.outputMode("update")
    .foreachBatch(ecrire_ventes)
    .option("checkpointLocation", args.checkpoint)
    .trigger(processingTime="20 seconds")
    .start()
)

requete.awaitTermination()