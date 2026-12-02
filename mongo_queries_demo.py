import uuid
from src.domain.models import TrackMetadataDTO
from src.infrastructure.repositories import TrackMetadataRepository
from src.application.handlers import TrackMetadataService


def run_demo():
    repo = TrackMetadataRepository()
    service = TrackMetadataService(metadata_repo=repo)

    print(f"=== 1. Загальна кількість записів у MongoDB: {service.get_total_count()} ===\n")

    # 2. Запит на запис одного нового треку
    new_track = TrackMetadataDTO(
        id=uuid.uuid4(),
        title="Bohemian Rhapsody",
        artist_name="Queen",
        album_title="A Night at the Opera",
        genre="Rock",
        release_year=1975,
        duration_sec=354,
        source_link="/q/queen/bohemian+rhapsody.html",
        artist_id=uuid.uuid4(),
        album_id=uuid.uuid4(),
    )
    created_id = service.save_metadata(new_track)
    print(f"=== 2. Запис (INSERT): створено трек з ID {created_id} ===")

    # 3. Пошук за ID
    found = service.get_metadata(created_id)
    print(f"=== 3. Пошук за ID ===\n  Знайдено: {found.artist_name} - {found.title} ({found.release_year}, {found.genre})\n")

    # 4. Пошук за виконавцем (regex, без урахування регістру)
    print("=== 4. Пошук за виконавцем ('ABBA', перші 5) ===")
    for t in service.search_by_artist("ABBA", limit=5):
        print(f"  • {t.artist_name} — {t.title} | Альбом: {t.album_title} ({t.release_year})")

    # 5. Пошук за назвою треку
    print("\n=== 5. Пошук за частиною назви ('Love', перші 5) ===")
    for t in service.search_by_title("Love", limit=5):
        print(f"  • {t.title} — {t.artist_name} [{t.genre}]")

    # 6. Фільтрація за жанром та діапазоном років
    print("\n=== 6. Фільтр: жанр Rock, 2000–2024 (перші 5) ===")
    for t in service.filter_by_genre_and_year("Rock", 2000, 2024, limit=5):
        print(f"  • {t.artist_name} — {t.title} ({t.release_year}, {t.duration_sec} с)")

    # 7. Оновлення (UPDATE)
    new_track.duration_sec = 355
    updated = repo.update(created_id, new_track)
    print(f"\n=== 7. Оновлення треку Bohemian Rhapsody (duration_sec=355): {updated} ===")

    # 8. Видалення тестового треку (DELETE)
    deleted = repo.delete(created_id)
    print(f"=== 8. Видалення тестового треку: {deleted} ===")


if __name__ == "__main__":
    run_demo()