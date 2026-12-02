import csv
import random
import time
import uuid
from pathlib import Path
from typing import List

from src.domain.models import TrackMetadataDTO
from src.infrastructure.repositories import ShardedTrackMetadataRepository

GENRES = ["Rock", "Pop", "Hip-Hop", "Jazz-Hop", "Indie", "Electronic", "Metal", "R&B"]
ALBUM_SUFFIXES = ["Greatest Hits", "Live Sessions", "Remastered", "Chronicles", "Volume 1"]


def load_sample_dtos(csv_path: str, max_records: int = 20000) -> List[TrackMetadataDTO]:
    """Готує вибірку DTO у пам'яті, щоб час читання CSV не спотворював заміри запису."""
    path = Path(csv_path)
    artist_cache = {}
    album_cache = {}
    dtos: List[TrackMetadataDTO] = []

    with open(path, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for idx, row in enumerate(reader):
            if idx >= max_records:
                break
            artist_name = row.get("artist", "Unknown Artist").strip()
            song_title = row.get("song", "Untitled").strip()
            source_link = row.get("link", "").strip()

            if artist_name not in artist_cache:
                artist_cache[artist_name] = {
                    "id": uuid.uuid4(),
                    "genre": random.choice(GENRES),
                }
            artist_info = artist_cache[artist_name]

            album_title = f"{artist_name} - {random.choice(ALBUM_SUFFIXES)}"
            album_key = (artist_name, album_title)
            if album_key not in album_cache:
                album_cache[album_key] = {
                    "id": uuid.uuid4(),
                    "year": random.randint(1975, 2024),
                }
            album_info = album_cache[album_key]

            dtos.append(
                TrackMetadataDTO(
                    id=uuid.uuid4(),
                    title=song_title,
                    artist_name=artist_name,
                    album_title=album_title,
                    genre=artist_info["genre"],
                    release_year=album_info["year"],
                    duration_sec=random.randint(120, 360),
                    source_link=source_link,
                    artist_id=artist_info["id"],
                    album_id=album_info["id"],
                )
            )
    return dtos


def benchmark_shards(dtos: List[TrackMetadataDTO], num_shards: int, batch_size: int = 1000) -> dict:
    repo = ShardedTrackMetadataRepository(num_shards=num_shards)
    repo.clear_all_shards()

    # Прогрів з'єднання
    _ = repo.shards[0].count_documents({})

    start = time.perf_counter()
    distribution = repo.bulk_insert_sharded(dtos, batch_size=batch_size)
    elapsed = time.perf_counter() - start

    total = sum(distribution.values())
    throughput = total / elapsed if elapsed > 0 else 0.0

    return {
        "shards": num_shards,
        "records": total,
        "elapsed_sec": round(elapsed, 4),
        "docs_per_sec": round(throughput, 1),
        "distribution": distribution,
    }


def main():
    csv_file = "data/spotify_millsongdata.csv"
    sample_size = 20000  # Можна змінити на None для всіх ~57 650 записів

    print(f"Підготовка {sample_size} записів із {csv_file}...")
    dtos = load_sample_dtos(csv_file, max_records=sample_size)
    print(f"Підготовлено {len(dtos)} DTO.\n")

    results = []
    for shard_count in [1, 3, 4]:
        metrics = benchmark_shards(dtos, num_shards=shard_count, batch_size=1000)
        results.append(metrics)
        print(
            f"Шардів: {metrics['shards']} | Записів: {metrics['records']} | "
            f"Час: {metrics['elapsed_sec']} с | Швидкість: {metrics['docs_per_sec']} док/с | "
            f"Розподіл: {metrics['distribution']}"
        )

    base_speed = results[0]["docs_per_sec"]
    print("\n--- Порівняльний аналіз ---")
    for r in results:
        gain = ((r["docs_per_sec"] - base_speed) / base_speed * 100) if base_speed > 0 else 0
        print(f"1 шарда -> {r['shards']} шарди: {r['docs_per_sec']} док/с ({gain:+.1f}% до швидкості 1 шарду)")


if __name__ == "__main__":
    main()