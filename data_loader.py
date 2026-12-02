import csv
import random
import time
import uuid
from pathlib import Path
from typing import Optional

from src.domain.models import TrackMetadataDTO
from src.infrastructure.repositories import TrackMetadataRepository

GENRES = [
    "Rock", "Pop", "Hip-Hop", "Jazz-Hop",
    "Indie", "Electronic", "Metal", "R&B"
]

ALBUM_SUFFIXES = [
    "Greatest Hits", "Live Sessions", "Remastered",
    "Chronicles", "Volume 1", "Anthology", "Echoes"
]


class MockDataGenerator:
    def __init__(self, csv_filepath: str):
        self.csv_filepath = Path(csv_filepath)
        self.artist_cache = {}
        self.album_cache = {}

    def _get_or_create_artist(self, artist_name: str) -> dict:
        if artist_name not in self.artist_cache:
            self.artist_cache[artist_name] = {
                "id": uuid.uuid4(),
                "name": artist_name,
                "genre": random.choice(GENRES),
            }
        return self.artist_cache[artist_name]

    def _get_or_create_album(self, artist_name: str, artist_id: uuid.UUID) -> dict:
        suffix = random.choice(ALBUM_SUFFIXES)
        album_title = f"{artist_name} - {suffix}"

        cache_key = (artist_name, album_title)
        if cache_key not in self.album_cache:
            self.album_cache[cache_key] = {
                "id": uuid.uuid4(),
                "artist_id": artist_id,
                "title": album_title,
                "release_year": random.randint(1975, 2024),
            }
        return self.album_cache[cache_key]

    def load_to_mongodb(
        self,
        repo: TrackMetadataRepository,
        batch_size: int = 1000,
        limit: Optional[int] = None,
        clear_before_load: bool = True,
    ):
        """Зчитує CSV, генерує метадані та записує їх у MongoDB батчами."""
        if not self.csv_filepath.exists():
            print(f"Помилка: Файл {self.csv_filepath} не знайдено.")
            return

        if clear_before_load:
            repo.collection.delete_many({})
            print("Колекцію track_cards очищено перед новим завантаженням.")

        start_time = time.time()
        batch = []
        total_inserted = 0

        with open(self.csv_filepath, mode="r", encoding="utf-8") as f:
            reader = csv.DictReader(f)

            for idx, row in enumerate(reader):
                if limit is not None and idx >= limit:
                    break

                artist_name = row.get("artist", "Unknown Artist").strip()
                song_title = row.get("song", "Untitled").strip()
                source_link = row.get("link", "").strip()

                artist = self._get_or_create_artist(artist_name)
                album = self._get_or_create_album(artist_name, artist["id"])

                dto = TrackMetadataDTO(
                    id=uuid.uuid4(),
                    title=song_title,
                    artist_name=artist["name"],
                    album_title=album["title"],
                    genre=artist["genre"],
                    release_year=album["release_year"],
                    duration_sec=random.randint(120, 360),
                    source_link=source_link,
                    artist_id=artist["id"],
                    album_id=album["id"],
                )
                batch.append(dto)

                if len(batch) >= batch_size:
                    total_inserted += repo.bulk_create(batch)
                    batch.clear()
                    print(f"Записано {total_inserted} треків...")

            if batch:
                total_inserted += repo.bulk_create(batch)

        elapsed = time.time() - start_time
        print(f"Готово! Усього записано {total_inserted} треків за {elapsed:.2f} сек.")
        print(f"Унікальних виконавців: {len(self.artist_cache)}, альбомів: {len(self.album_cache)}")


if __name__ == "__main__":
    repo = TrackMetadataRepository()
    generator = MockDataGenerator(csv_filepath="data/spotify_millsongdata.csv")
    # limit=None завантажить усі ~57 650 треків (займає приблизно 3-6 секунд)
    generator.load_to_mongodb(repo=repo, batch_size=1000, limit=None)