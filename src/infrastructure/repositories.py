import os
from typing import List, Optional
from uuid import UUID
from pymongo import MongoClient, ASCENDING
import hashlib
from concurrent.futures import ThreadPoolExecutor

from src.application.handlers import (
    ITrackMetadataRepository,
    ITrackLyricsRepository,
)
from src.domain.models import TrackMetadataDTO, TrackLyricsDTO


class TrackMetadataRepository(ITrackMetadataRepository):
    """
    Адаптер для збереження та пошуку денормалізованих карток треків у MongoDB.
    Колекція: track_cards
    """

    def __init__(
        self,
        mongo_uri: Optional[str] = None,
        db_name: str = "music_catalog",
        collection_name: str = "track_cards",
    ):
        uri = mongo_uri or os.getenv("MONGO_URI", "mongodb://localhost:27017/")
        self.client = MongoClient(uri)
        self.db = self.client[db_name]
        self.collection = self.db[collection_name]

        # Індекси для швидкого пошуку
        self.collection.create_index([("artist.name", ASCENDING)])
        self.collection.create_index([("title", ASCENDING)])
        self.collection.create_index([("artist.genre", ASCENDING), ("album.release_year", ASCENDING)])

    @staticmethod
    def _to_document(dto: TrackMetadataDTO) -> dict:
        """Перетворює DTO у JSON/BSON документ формату track_cards"""
        return {
            "_id": str(dto.id),
            "title": dto.title,
            "duration_sec": dto.duration_sec,
            "source_link": dto.source_link,
            "artist": {
                "id": str(dto.artist_id) if dto.artist_id else None,
                "name": dto.artist_name,
                "genre": dto.genre,
            },
            "album": {
                "id": str(dto.album_id) if dto.album_id else None,
                "title": dto.album_title,
                "release_year": dto.release_year,
            },
        }

    @staticmethod
    def _to_dto(doc: dict) -> TrackMetadataDTO:
        """Перетворює документ MongoDB назад у TrackMetadataDTO"""
        artist = doc.get("artist", {})
        album = doc.get("album", {})
        return TrackMetadataDTO(
            id=UUID(doc["_id"]),
            title=doc["title"],
            artist_name=artist.get("name", ""),
            album_title=album.get("title", ""),
            genre=artist.get("genre", ""),
            release_year=album.get("release_year", 0),
            duration_sec=doc.get("duration_sec", 0),
            source_link=doc.get("source_link", ""),
            artist_id=UUID(artist["id"]) if artist.get("id") else None,
            album_id=UUID(album["id"]) if album.get("id") else None,
        )

    #  ЗАПИТИ НА ЗАПИС

    def create(self, dto: TrackMetadataDTO) -> UUID:
        doc = self._to_document(dto)
        self.collection.insert_one(doc)
        return dto.id

    def bulk_create(self, dtos: List[TrackMetadataDTO]) -> int:
        if not dtos:
            return 0
        docs = [self._to_document(dto) for dto in dtos]
        result = self.collection.insert_many(docs, ordered=False)
        return len(result.inserted_ids)

    # ЗАПИТИ НА ПОШУК ТА ЧИТАННЯ

    def get_by_id(self, track_id: UUID) -> Optional[TrackMetadataDTO]:
        doc = self.collection.find_one({"_id": str(track_id)})
        if not doc:
            return None
        return self._to_dto(dict(doc))

    def find_by_artist(self, artist_name: str, limit: int = 10) -> List[TrackMetadataDTO]:
        cursor = self.collection.find(
            {"artist.name": {"$regex": artist_name, "$options": "i"}}
        ).limit(limit)
        return [self._to_dto(doc) for doc in cursor]

    def find_by_title(self, title_query: str, limit: int = 10) -> List[TrackMetadataDTO]:
        cursor = self.collection.find(
            {"title": {"$regex": title_query, "$options": "i"}}
        ).limit(limit)
        return [self._to_dto(doc) for doc in cursor]

    def find_by_genre_and_year(
        self, genre: str, min_year: int, max_year: int, limit: int = 10
    ) -> List[TrackMetadataDTO]:
        cursor = self.collection.find(
            {
                "artist.genre": genre,
                "album.release_year": {"$gte": min_year, "$lte": max_year},
            }
        ).limit(limit)
        return [self._to_dto(doc) for doc in cursor]

    def count_tracks(self) -> int:
        return self.collection.count_documents({})

    # ОНОВЛЕННЯ ТА ВИДАЛЕННЯ

    def update(self, track_id: UUID, dto: TrackMetadataDTO) -> bool:
        doc = self._to_document(dto)
        doc.pop("_id", None)
        result = self.collection.update_one({"_id": str(track_id)}, {"$set": doc})
        return result.modified_count > 0

    def delete(self, track_id: UUID) -> bool:
        result = self.collection.delete_one({"_id": str(track_id)})
        return result.deleted_count > 0


class TrackLyricsRepository(ITrackLyricsRepository):
    """Адаптер для роботи з текстами пісень у Elasticsearch (заглушка для наступного етапу)."""

    def index(self, dto: TrackLyricsDTO) -> None:
        pass

    def get_by_track_id(self, track_id: UUID) -> Optional[TrackLyricsDTO]:
        pass

    def search_by_text(self, text: str) -> List[UUID]:
        pass

    def delete(self, track_id: UUID) -> bool:
        pass


class ShardedTrackMetadataRepository:
    """
    Шардований адаптер поверх 3 незалежних вузлів MongoDB (порти 27021, 27022, 27023).
    """

    DEFAULT_SHARD_URIS = [
        "mongodb://localhost:27021/",
        "mongodb://localhost:27022/",
        "mongodb://localhost:27023/",
    ]

    def __init__(
        self,
        num_shards: int = 3,
        mongo_uri: Optional[str] = None,
        db_name: str = "music_catalog_sharded",
    ):
        if num_shards < 1:
            raise ValueError("num_shards має бути >= 1")
        self.num_shards = num_shards
        self.db_name = db_name
        self.main_client = MongoClient(
            mongo_uri or os.getenv("MONGO_URI", "mongodb://localhost:27017/"),
            serverSelectionTimeoutMS=1500,
        )

        # Підключення до окремих контейнерів-шардів
        self.shard_clients: List[MongoClient] = []
        self.shards = []
        for i in range(num_shards):
            if mongo_uri is not None:
                uri = mongo_uri
            else:
                uri = os.getenv(
                    f"MONGO_SHARD_{i}_URI",
                    self.DEFAULT_SHARD_URIS[i] if i < len(self.DEFAULT_SHARD_URIS) else "mongodb://localhost:27017/",
                )
            cli = MongoClient(uri, serverSelectionTimeoutMS=1500, socketTimeoutMS=2500)
            self.shard_clients.append(cli)
            col = cli[db_name][f"track_cards_shard_{i}"]
            self.shards.append(col)
            try:
                col.create_index([("artist.id", ASCENDING)])
                col.create_index([("artist.name", ASCENDING)])
            except Exception:
                pass

    def get_shard_index(self, artist_id: Optional[UUID], artist_name: str) -> int:
        if self.num_shards == 1:
            return 0
        key_str = str(artist_id) if artist_id else artist_name
        digest = hashlib.md5(key_str.encode("utf-8")).hexdigest()
        return int(digest, 16) % self.num_shards

    def insert_one_sharded(self, dto: TrackMetadataDTO) -> int:
        shard_idx = self.get_shard_index(dto.artist_id, dto.artist_name)
        doc = TrackMetadataRepository._to_document(dto)
        self.shards[shard_idx].insert_one(doc)
        return shard_idx

    def bulk_insert_sharded(self, dtos: List[TrackMetadataDTO], batch_size: int = 1000) -> dict:
        buckets: List[List[dict]] = [[] for _ in range(self.num_shards)]
        per_shard_counts = [0] * self.num_shards

        for dto in dtos:
            idx = self.get_shard_index(dto.artist_id, dto.artist_name)
            buckets[idx].append(TrackMetadataRepository._to_document(dto))
            if len(buckets[idx]) >= batch_size:
                res = self.shards[idx].insert_many(buckets[idx], ordered=False)
                per_shard_counts[idx] += len(res.inserted_ids)
                buckets[idx].clear()

        for idx, docs in enumerate(buckets):
            if docs:
                res = self.shards[idx].insert_many(docs, ordered=False)
                per_shard_counts[idx] += len(res.inserted_ids)

        return {f"shard_{i}": per_shard_counts[i] for i in range(self.num_shards)}

    def clear_all_shards(self) -> None:
        for col in self.shards:
            try:
                col.delete_many({})
            except Exception:
                pass

    def ensure_seeded_from_main(self, limit: int = 20000) -> int:
        total = 0
        for col in self.shards:
            try:
                total += col.count_documents({})
            except Exception:
                pass
        if total > 0:
            return total

        main_col = self.main_client["music_catalog"]["track_cards"]
        cursor = main_col.find({}).limit(limit)
        buckets: List[List[dict]] = [[] for _ in range(self.num_shards)]
        inserted = 0

        for doc in cursor:
            artist_obj = doc.get("artist", {})
            artist_id_str = artist_obj.get("id")
            artist_name = artist_obj.get("name", "Unknown")
            artist_uuid = UUID(artist_id_str) if artist_id_str else None
            idx = self.get_shard_index(artist_uuid, artist_name)
            buckets[idx].append(doc)
            if len(buckets[idx]) >= 1000:
                try:
                    self.shards[idx].insert_many(buckets[idx], ordered=False)
                    inserted += len(buckets[idx])
                except Exception:
                    pass
                buckets[idx].clear()

        for idx, docs in enumerate(buckets):
            if docs:
                try:
                    self.shards[idx].insert_many(docs, ordered=False)
                    inserted += len(docs)
                except Exception:
                    pass
        return inserted

    def map_reduce_query(self, query_text: str = "", min_year: int = 1975, max_year: int = 2024) -> dict:
        self.ensure_seeded_from_main(limit=20000)
        q = query_text.strip()

        def map_worker(shard_idx: int) -> dict:
            col = self.shards[shard_idx]
            mongo_filter: dict = {"album.release_year": {"$gte": min_year, "$lte": max_year}}
            if q:
                mongo_filter["$or"] = [
                    {"title": {"$regex": q, "$options": "i"}},
                    {"artist.name": {"$regex": q, "$options": "i"}},
                ]
            try:
                pipeline = [
                    {"$match": mongo_filter},
                    {
                        "$group": {
                            "_id": "$artist.genre",
                            "count": {"$sum": 1},
                            "total_duration": {"$sum": "$duration_sec"},
                        }
                    },
                ]
                genre_stats = list(col.aggregate(pipeline))
                sample_docs = list(col.find(mongo_filter).limit(5))
                samples = [
                    {
                        "shard": f"shard_{shard_idx}",
                        "title": d.get("title", ""),
                        "artist_name": d.get("artist", {}).get("name", ""),
                        "genre": d.get("artist", {}).get("genre", ""),
                        "release_year": d.get("album", {}).get("release_year", 0),
                        "duration_sec": d.get("duration_sec", 0),
                    }
                    for d in sample_docs
                ]
                return {"shard": f"shard_{shard_idx}", "online": True, "genre_stats": genre_stats, "samples": samples}
            except Exception:
                # Шарда впала — повертаємо порожній результат без падіння всього пошуку!
                return {"shard": f"shard_{shard_idx}", "online": False, "genre_stats": [], "samples": []}

        with ThreadPoolExecutor(max_workers=self.num_shards) as pool:
            map_outputs = list(pool.map(map_worker, range(self.num_shards)))

        reduced_genres: dict = {}
        shard_breakdown: List[dict] = []
        merged_samples: List[dict] = []

        for part in map_outputs:
            shard_name = part["shard"]
            shard_matched = 0
            for item in part["genre_stats"]:
                genre = item["_id"] or "Unknown"
                cnt = item["count"]
                dur = item["total_duration"]
                shard_matched += cnt
                if genre not in reduced_genres:
                    reduced_genres[genre] = {
                        "genre": genre,
                        "total_tracks": 0,
                        "total_duration_sec": 0,
                        "shards_involved": set(),
                    }
                reduced_genres[genre]["total_tracks"] += cnt
                reduced_genres[genre]["total_duration_sec"] += dur
                reduced_genres[genre]["shards_involved"].add(shard_name)

            shard_breakdown.append(
                {
                    "shard": shard_name,
                    "online": part["online"],
                    "matched_docs": shard_matched,
                }
            )
            merged_samples.extend(part["samples"])

        final_genres = []
        for g_data in reduced_genres.values():
            total_t = g_data["total_tracks"]
            avg_dur = round(g_data["total_duration_sec"] / total_t, 1) if total_t > 0 else 0.0
            final_genres.append(
                {
                    "genre": g_data["genre"],
                    "total_tracks": total_t,
                    "avg_duration_sec": avg_dur,
                    "shards": sorted(list(g_data["shards_involved"])),
                }
            )
        final_genres.sort(key=lambda x: x["total_tracks"], reverse=True)

        return {
            "query": q if q else "* (усі треки)",
            "year_range": f"{min_year}–{max_year}",
            "num_shards": self.num_shards,
            "total_matched": sum(s["matched_docs"] for s in shard_breakdown),
            "shard_breakdown": shard_breakdown,
            "reduced_by_genre": final_genres,
            "sample_tracks": merged_samples[:15],
            }