from pymongo import MongoClient

col = MongoClient("mongodb://localhost:27017")["invernadero"]["alertas_temperatura"]
total = col.count_documents({})
menores = col.count_documents({"temperatura": {"$lte": 30}})
print(f"Total de documentos: {total}")
print(f"Documentos con temperatura <= 30: {menores}  (debe ser 0)\n")
for doc in col.find({}, {"_id": 0}):
    print(doc)