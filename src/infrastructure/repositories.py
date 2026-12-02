import os
from typing import List, Optional
from uuid import UUID
from pymongo import MongoClient, ASCENDING
import hashlib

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

    # --- ЗАПИТИ НА ЗАПИС ---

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

    # --- ЗАПИТИ НА ПОШУК ТА ЧИТАННЯ ---

    def get_by_id(self, track_id: UUID) -> Optional[TrackMetadataDTO]:
        doc = self.collection.find_one({"_id": str(track_id)})
        return self._to_dto(doc) if doc else None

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

    # --- ОНОВЛЕННЯ ТА ВИДАЛЕННЯ ---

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

import hashlib


class ShardedTrackMetadataRepository:
    """
    Шардований адаптер поверх MongoDB для порівняння запису на 1 шарду та на 3+ шардів.
    Кожен шардується у власну колекцію/базу (або окремий вузол/кластер).
    """

    def __init__(
        self,
        num_shards: int = 3,
        mongo_uri: Optional[str] = None,
        db_name: str = "music_catalog_sharded",
    ):
        if num_shards < 1:
            raise ValueError("num_shards має бути >= 1")
        self.num_shards = num_shards
        uri = mongo_uri or os.getenv("MONGO_URI", "mongodb://localhost:27017/")
        self.client = MongoClient(uri)
        self.db = self.client[db_name]

        # Створюємо окрему колекцію-шард для кожного шарду (shard_0, shard_1, ...)
        self.shards = [self.db[f"track_cards_shard_{i}"] for i in range(num_shards)]
        for col in self.shards:
            col.create_index([("artist.id", ASCENDING)])
            col.create_index([("artist.name", ASCENDING)])

    def get_shard_index(self, artist_id: Optional[UUID], artist_name: str) -> int:
        """Визначає номер шарду за ключем шардінгу (artist_id або ім'я артиста)."""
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
        """
        Розподіляє DTO по шардах і записує батчами.
        Повертає кількість записаних документів по кожному шарду.
        """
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
            col.delete_many({})