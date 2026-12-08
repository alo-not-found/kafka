from pymongo import MongoClient

col = MongoClient("mongodb://localhost:27017")["invernadero"]["telemetria_enriquecida"]
print(f"Total de documentos: {col.count_documents({})}\n")
for doc in col.find({}, {"_id": 0}):
    print(doc)