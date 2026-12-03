from uuid import uuid4

from src.domain.models import TrackMetadataDTO
from src.infrastructure.orm import PostgresORMTrackRepository


def main():
    repo = PostgresORMTrackRepository()
    print("=== ПЕРЕВІРКА SQLAlchemy ORM (PostgreSQL) ===")
    print(f"1. Усього треків у PostgreSQL (через ORM): {repo.count_tracks()}")

    # Пошук через ORM JOIN (TrackORM -> AlbumORM -> ArtistORM)
    queen_tracks = repo.find_by_artist("Queen", limit=3)
    print(f"2. Знайдено треків Queen (ORM JOIN, limit=3): {len(queen_tracks)}")
    for t in queen_tracks:
        print(f"   - {t.artist_name} | {t.title} ({t.album_title}, {t.release_year}, {t.genre})")

    # CREATE через ORM
    new_id = uuid4()
    test_dto = TrackMetadataDTO(
        id=new_id,
        title="ORM Test Symphony",
        artist_name="SQLAlchemy Band",
        album_title="Declarative Hits",
        genre="Rock",
        release_year=2026,
        duration_sec=245,
        source_link="https://example.com/orm-test",
        artist_id=uuid4(),
        album_id=uuid4(),
    )
    repo.create(test_dto)
    created = repo.get_by_id(new_id)
    print(f"3. CREATE + READ (ORM): {created.artist_name} — {created.title} ({created.duration_sec} с)")

    # UPDATE через ORM
    repo.update_duration(new_id, 300)
    updated = repo.get_by_id(new_id)
    print(f"4. UPDATE (ORM): нова тривалість = {updated.duration_sec} с")

    # DELETE через ORM
    deleted = repo.delete(new_id)
    after_delete = repo.get_by_id(new_id)
    print(f"5. DELETE (ORM): видалено={deleted}, повторний пошук={after_delete}")


if __name__ == "__main__":
    main()