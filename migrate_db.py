import argparse
import os
import time
from typing import Optional
import psycopg2
from psycopg2.extras import execute_values
from pymongo import MongoClient


class DatabaseMigrator:
    """
    Універсальний мігратор даних для Music Catalog:
    1) mongo_to_mongo: перенесення колекції track_cards на інший сервер або в іншу БД MongoDB.
    2) mongo_to_postgres: розкладання денормалізованих документів MongoDB у нормалізовані таблиці PostgreSQL (artists, albums, tracks).
    """

    def __init__(self, source_mongo_uri: Optional[str] = None, source_db: str = "music_catalog"):
        self.source_uri = source_mongo_uri or os.getenv("MONGO_URI", "mongodb://localhost:27017/")
        self.source_db_name = source_db

    def migrate_mongo_to_mongo(
        self,
        target_mongo_uri: str,
        target_db: str = "music_catalog_migrated",
        target_collection: str = "track_cards",
        batch_size: int = 1000,
        limit: Optional[int] = None,
        drop_target: bool = True,
    ) -> dict:
        t0 = time.perf_counter()
        src_client = MongoClient(self.source_uri)
        dst_client = MongoClient(target_mongo_uri)

        src_col = src_client[self.source_db_name]["track_cards"]
        dst_col = dst_client[target_db][target_collection]

        if drop_target:
            dst_col.delete_many({})

        cursor = src_col.find({}).limit(limit) if limit else src_col.find({})
        batch = []
        migrated_count = 0

        for doc in cursor:
            batch.append(doc)
            if len(batch) >= batch_size:
                dst_col.insert_many(batch, ordered=False)
                migrated_count += len(batch)
                batch.clear()

        if batch:
            dst_col.insert_many(batch, ordered=False)
            migrated_count += len(batch)

        # Переносимо індекси на цільову БД
        dst_col.create_index("artist.name")
        dst_col.create_index("title")
        dst_col.create_index([("artist.genre", 1), ("album.release_year", 1)])

        verified_count = dst_col.count_documents({})
        elapsed_sec = round(time.perf_counter() - t0, 4)

        return {
            "mode": "MongoDB -> MongoDB (інший сервер / БД)",
            "source": f"{self.source_uri} [{self.source_db_name}.track_cards]",
            "target": f"{target_mongo_uri} [{target_db}.{target_collection}]",
            "migrated_records": migrated_count,
            "verified_target_records": verified_count,
            "elapsed_sec": elapsed_sec,
            "status": "SUCCESS" if migrated_count == verified_count else "WARNING",
        }

    def migrate_mongo_to_postgres(
        self,
        pg_dsn: Optional[str] = None,
        limit: Optional[int] = None,
        recreate_tables: bool = True,
    ) -> dict:
        t0 = time.perf_counter()
        dsn = pg_dsn or os.getenv(
            "POSTGRES_URI",
            "postgresql://postgres:postgres@localhost:5432/music_catalog",
        )
        src_client = MongoClient(self.source_uri)
        src_col = src_client[self.source_db_name]["track_cards"]

        conn = psycopg2.connect(dsn)
        cur = conn.cursor()

        if recreate_tables:
            cur.execute(
                """
                DROP TABLE IF EXISTS tracks CASCADE;
                DROP TABLE IF EXISTS albums CASCADE;
                DROP TABLE IF EXISTS artists CASCADE;
                """
            )

        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS artists (
                id VARCHAR(64) PRIMARY KEY,
                name TEXT NOT NULL,
                genre VARCHAR(64) NOT NULL
            );
            CREATE TABLE IF NOT EXISTS albums (
                id VARCHAR(64) PRIMARY KEY,
                artist_id VARCHAR(64) REFERENCES artists(id) ON DELETE CASCADE,
                title TEXT NOT NULL,
                release_year INT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS tracks (
                id VARCHAR(64) PRIMARY KEY,
                album_id VARCHAR(64) REFERENCES albums(id) ON DELETE CASCADE,
                title TEXT NOT NULL,
                duration_sec INT NOT NULL,
                source_link TEXT
            );
            """
        )

        cursor = src_col.find({}).limit(limit) if limit else src_col.find({})
        artists_map = {}
        albums_map = {}
        tracks_rows = []

        for doc in cursor:
            artist = doc.get("artist", {})
            album = doc.get("album", {})

            a_id = str(artist.get("id") or f"art_{artist.get('name', 'unknown')}")
            al_id = str(album.get("id") or f"alb_{album.get('title', 'unknown')}")
            t_id = str(doc.get("_id"))

            if a_id not in artists_map:
                artists_map[a_id] = (
                    a_id,
                    artist.get("name", "Unknown"),
                    artist.get("genre", "Unknown"),
                )

            if al_id not in albums_map:
                albums_map[al_id] = (
                    al_id,
                    a_id,
                    album.get("title", "Unknown Album"),
                    int(album.get("release_year", 2000)),
                )

            tracks_rows.append(
                (
                    t_id,
                    al_id,
                    doc.get("title", "Untitled"),
                    int(doc.get("duration_sec", 180)),
                    doc.get("source_link", ""),
                )
            )

        execute_values(
            cur,
            "INSERT INTO artists (id, name, genre) VALUES %s ON CONFLICT (id) DO NOTHING",
            list(artists_map.values()),
        )
        execute_values(
            cur,
            "INSERT INTO albums (id, artist_id, title, release_year) VALUES %s ON CONFLICT (id) DO NOTHING",
            list(albums_map.values()),
        )
        execute_values(
            cur,
            "INSERT INTO tracks (id, album_id, title, duration_sec, source_link) VALUES %s ON CONFLICT (id) DO NOTHING",
            tracks_rows,
        )

        conn.commit()
        cur.execute("SELECT COUNT(*) FROM tracks;")
        verified_tracks = cur.fetchone()[0]
        cur.close()
        conn.close()

        elapsed_sec = round(time.perf_counter() - t0, 4)

        return {
            "mode": "MongoDB (NoSQL) -> PostgreSQL (SQL, 3NF)",
            "source": f"{self.source_uri} [{self.source_db_name}.track_cards]",
            "target": dsn,
            "migrated_artists": len(artists_map),
            "migrated_albums": len(albums_map),
            "migrated_records": len(tracks_rows),
            "verified_target_records": verified_tracks,
            "elapsed_sec": elapsed_sec,
            "status": "SUCCESS" if len(tracks_rows) == verified_tracks else "WARNING",
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Міграція даних Music Catalog між БД та серверами")
    parser.add_argument("--mode", choices=["mongo_to_mongo", "mongo_to_postgres"], default="mongo_to_postgres")
    parser.add_argument("--target-uri", default="", help="URI цільової БД (MongoDB або PostgreSQL)")
    parser.add_argument("--target-db", default="music_catalog_migrated", help="Назва цільової БД для MongoDB")
    parser.add_argument("--limit", type=int, default=0, help="Обмеження кількості записів (0 = усі 57 650)")
    args = parser.parse_args()

    migrator = DatabaseMigrator()
    lim = args.limit if args.limit > 0 else None

    if args.mode == "mongo_to_mongo":
        uri = args.target_uri or "mongodb://localhost:27017/"
        report = migrator.migrate_mongo_to_mongo(target_mongo_uri=uri, target_db=args.target_db, limit=lim)
    else:
        uri = args.target_uri or None
        report = migrator.migrate_mongo_to_postgres(pg_dsn=uri, limit=lim)

    print("\n=== ЗВІТ ПРО МІГРАЦІЮ ДАНИХ ===")
    for k, v in report.items():
        print(f"{k}: {v}")