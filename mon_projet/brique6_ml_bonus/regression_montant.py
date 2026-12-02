# Brique 6 (bonus) - Prediction du montant d'une commande avec Spark MLlib (Sujet A)
# Regression lineaire a partir de la categorie, de la quantite et de l'heure.
# Lancement : docker exec labo python /travail/brique6_ml_bonus/regression_montant.py

import argparse
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

parser = argparse.ArgumentParser()
parser.add_argument("--entree", default="/donnees/copie_hdfs/commandes_historique.csv")
args = parser.parse_args()

spark = SparkSession.builder.appName("regression_montant").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

commandes = spark.read.csv(args.entree, header=True, inferSchema=True)
donnees = (
    commandes.withColumn("montant", F.col("quantite") * F.col("prix_unitaire"))
    .withColumn("heure", F.hour(F.to_timestamp("horodatage")))
    .select("categorie", "quantite", "heure", "montant")
)

# separation apprentissage (80 %) / test (20 %)
apprentissage, test = donnees.randomSplit([0.8, 0.2], seed=42)
print("apprentissage :", apprentissage.count(), "commandes, test :", test.count(), "commandes")

# pipeline : categorie encodee en one-hot, puis regression lineaire
pipeline = Pipeline(stages=[
    StringIndexer(inputCol="categorie", outputCol="categorie_num", handleInvalid="keep"),
    OneHotEncoder(inputCols=["categorie_num"], outputCols=["categorie_vec"]),
    VectorAssembler(inputCols=["categorie_vec", "quantite", "heure"], outputCol="features"),
    LinearRegression(featuresCol="features", labelCol="montant"),
])
modele = pipeline.fit(apprentissage)
predictions = modele.transform(test)

rmse = RegressionEvaluator(labelCol="montant", metricName="rmse")
r2 = RegressionEvaluator(labelCol="montant", metricName="r2")

# modele naif : predit toujours le montant moyen de l'apprentissage
moyenne = apprentissage.agg(F.avg("montant")).first()[0]
naif = test.withColumn("prediction", F.lit(moyenne))

print("\nmontant moyen (apprentissage) :", round(moyenne, 2), "EUR")
print("\nmodele                RMSE (EUR)    R2")
print("regression lineaire  ", round(rmse.evaluate(predictions), 2), "      ", round(r2.evaluate(predictions), 3))
print("modele naif (moyenne)", round(rmse.evaluate(naif), 2), "      ", round(r2.evaluate(naif), 3))

print("\nexemples de predictions sur le jeu de test :")
predictions.select("categorie", "quantite", "heure", "montant", F.round("prediction", 2).alias("prediction")).show(5)

spark.stop()