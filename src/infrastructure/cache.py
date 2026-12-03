import json
import os
import re
from typing import Optional
import redis


class RedisSearchCache:
    """
    Адаптер кешування результатів пошуку у Redis із нормалізацією ключів:
    - нижній регістр
    - очищення зайвих символів
    - алфавітне сортування слів ("Bohemian Rhapsody" == "rhapsody bohemian")
    """

    def __init__(self, redis_url: Optional[str] = None, ttl_seconds: int = 300):
        url = redis_url or os.getenv("REDIS_URI", "redis://localhost:6379/0")
        self.ttl = ttl_seconds
        self.client = redis.Redis.from_url(url, decode_responses=True)

    @staticmethod
    def normalize_text(text: str) -> str:
        words = re.findall(r"[a-zA-Zа-яА-ЯіІїЇєЄґҐ0-9]+", text.lower())
        words.sort()
        return " ".join(words)

    def build_cache_key(
        self,
        artist: Optional[str] = None,
        title: Optional[str] = None,
        genre: Optional[str] = None,
        limit: int = 25,
    ) -> str:
        norm_artist = self.normalize_text(artist) if artist else "-"
        norm_title = self.normalize_text(title) if title else "-"
        norm_genre = genre.strip().lower() if genre else "default_rock"
        return f"search:a={norm_artist}|t={norm_title}|g={norm_genre}|l={limit}"

    def get(self, key: str) -> Optional[dict]:
        try:
            raw = self.client.get(key)
            return json.loads(raw) if raw else None
        except redis.RedisError:
            return None

    def set(self, key: str, value: dict) -> None:
        try:
            self.client.setex(key, self.ttl, json.dumps(value, ensure_ascii=False))
        except redis.RedisError:
            pass

    def invalidate_all_searches(self) -> int:
        try:
            keys = list(self.client.scan_iter("search:*"))
            if keys:
                return int(self.client.delete(*keys))
            return 0
        except redis.RedisError:
            return 0

    def get_stats(self) -> dict:
        try:
            info = self.client.info("stats")
            keys_count = sum(1 for _ in self.client.scan_iter("search:*"))
            return {
                "connected": True,
                "cached_queries": keys_count,
                "keyspace_hits": info.get("keyspace_hits", 0),
                "keyspace_misses": info.get("keyspace_misses", 0),
                "ttl_seconds": self.ttl,
            }
        except redis.RedisError as e:
            return {"connected": False, "error": str(e)}