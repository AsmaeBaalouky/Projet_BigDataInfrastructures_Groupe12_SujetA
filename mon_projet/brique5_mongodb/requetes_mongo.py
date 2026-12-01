# Brique 5 - Requetes sur les resultats stockes dans MongoDB (Sujet A)
# Lancement : docker exec labo python /travail/brique5_mongodb/requetes_mongo.py

import argparse
from pymongo import MongoClient

parser = argparse.ArgumentParser()
parser.add_argument("--uri", default="mongodb://mongo:27017")
parser.add_argument("--base", default="ecommerce")
args = parser.parse_args()

base = MongoClient(args.uri)[args.base]

print("Collection ventes_historique :", base.ventes_historique.count_documents({}), "documents")
print("Collection ventes_live :", base.ventes_live.count_documents({}), "fenetres")

# (a) les fenetres de la categorie Sport (find)
print("\n(a) Fenetres de la categorie Sport")
for f in base.ventes_live.find({"categorie": "Sport"}, {"_id": 0}).sort("debut", 1):
    print(f["debut"], "->", f["fin"], "|", f["nb_commandes"], "commandes |", f["ca_total"], "EUR")

# (b) chiffre d'affaires total par categorie dans ventes_live ($group puis $sort)
print("\n(b) Chiffre d'affaires total par categorie (ventes_live)")
pipeline = [
    {"$group": {"_id": "$categorie", "ca_total": {"$sum": "$ca_total"}, "nb_commandes": {"$sum": "$nb_commandes"}}},
    {"$sort": {"ca_total": -1}},
]
for r in base.ventes_live.aggregate(pipeline):
    print(r["_id"], ":", round(r["ca_total"], 2), "EUR (", r["nb_commandes"], "commandes )")