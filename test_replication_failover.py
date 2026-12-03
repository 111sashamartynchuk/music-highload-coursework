import time
from uuid import uuid4
from pymongo import MongoClient, ReadPreference, WriteConcern


REPLICA_URI = "mongodb://host.docker.internal:27018,host.docker.internal:27019,host.docker.internal:27020/?replicaSet=rs0"


def check_cluster_status(client: MongoClient):
    hello = client.admin.command("hello")
    print(f"Поточний Primary: {hello.get('primary')}")
    print(f"Усі вузли кластера: {hello.get('hosts')}")


def main():
    client = MongoClient(REPLICA_URI, serverSelectionTimeoutMS=8000)
    print("=== ПЕРЕВІРКА РЕПЛІКАЦІЇ MONGODB (REPLICA SET rs0) ===")
    check_cluster_status(client)

    db = client["music_catalog_ha"]

    # 1. Запис із гарантією підтвердження більшістю вузлів (w="majority", j=True)
    col_write = db.get_collection(
        "track_cards",
        write_concern=WriteConcern(w="majority", j=True),
    )
    track_id = str(uuid4())
    doc = {
        "_id": track_id,
        "title": "High Availability Anthem",
        "artist": {"name": "Replica Band", "genre": "Rock"},
        "album": {"title": "Zero Downtime", "release_year": 2026},
    }
    col_write.insert_one(doc)
    print(f"1. Записано на Primary з w='majority', j=True: _id={track_id}")

    # 2. Читання спеціально із Secondary-репліки
    time.sleep(0.5)
    col_read_secondary = db.get_collection(
        "track_cards",
        read_preference=ReadPreference.SECONDARY,
    )
    replicated_doc = col_read_secondary.find_one({"_id": track_id})
    print(f"2. Прочитано із SECONDARY-ноди: {replicated_doc is not None} -> {replicated_doc.get('title') if replicated_doc else None}")

    print("\nДля тесту Failover виконайте в іншому вікні: docker stop mongo_rs1")
    print("Після зупинки Primary за 3-5 с кластер автоматично обере нового Primary (mongo_rs2 або mongo_rs3),")
    print("а записаний документ залишиться доступним без втрати даних.")


if __name__ == "__main__":
    main()