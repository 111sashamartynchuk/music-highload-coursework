import uuid
import pytest

from src.application.handlers import TrackMetadataService
from src.domain.models import TrackMetadataDTO
from src.infrastructure.repositories import (
    ShardedTrackMetadataRepository,
    TrackMetadataRepository,
)
from ui_app import CreateTrackRequest, TrackController


@pytest.fixture(scope="module")
def mongo_repo():
    """Підключення до тестової колекції MongoDB, щоб не засмічувати основні 57 650 записів."""
    repo = TrackMetadataRepository(
        db_name="music_catalog_test",
        collection_name="track_cards_test",
    )
    repo.collection.delete_many({})
    yield repo
    repo.collection.delete_many({})


@pytest.fixture(scope="module")
def metadata_service(mongo_repo):
    return TrackMetadataService(metadata_repo=mongo_repo)


@pytest.fixture(scope="module")
def track_controller(metadata_service):
    return TrackController(service=metadata_service)


def test_write_and_sharding_routing(metadata_service):
    """
    1. Тест на запис в БД та шардінг:
    Перевіряємо, що об'єкт коректно серіалізується, детерміновано проходить через шардінг-ключ
    artist_id та записується у MongoDB без втрати полів.
    """
    artist_id = uuid.uuid4()
    album_id = uuid.uuid4()
    track_id = uuid.uuid4()

    dto = TrackMetadataDTO(
        id=track_id,
        title="Test Write Track",
        artist_name="Test Queen Band",
        album_title="Test Queen Band - Remastered",
        genre="Rock",
        release_year=2024,
        duration_sec=245,
        source_link="/t/test/track.html",
        artist_id=artist_id,
        album_id=album_id,
    )

    # Перевірка консистентності шардінг-ключа (однаковий artist_id -> завжди той самий шард)
    sharded_repo = ShardedTrackMetadataRepository(
        num_shards=3, db_name="music_catalog_test"
    )
    shard_1 = sharded_repo.get_shard_index(artist_id, dto.artist_name)
    shard_2 = sharded_repo.get_shard_index(artist_id, dto.artist_name)
    assert 0 <= shard_1 < 3
    assert shard_1 == shard_2

    # Запис у MongoDB і перевірка, що всі атрибути збереглися
    saved_id = metadata_service.save_metadata(dto)
    assert saved_id == track_id

    restored = metadata_service.get_metadata(track_id)
    assert restored is not None
    assert restored.title == "Test Write Track"
    assert restored.artist_name == "Test Queen Band"
    assert restored.artist_id == artist_id
    assert restored.album_id == album_id
    assert restored.release_year == 2024


def test_search_positive_with_unique_marker(metadata_service):
    """
    2. Позитивний тест на пошук в БД:
    Запис документа з унікальним маркером -> пошук за цим маркером -> документ знайдено.
    """
    unique_marker = f"MARKER_{uuid.uuid4().hex[:8]}"
    dto = TrackMetadataDTO(
        id=uuid.uuid4(),
        title=f"Secret Song {unique_marker}",
        artist_name=f"Artist {unique_marker}",
        album_title="Marker Album",
        genre="Indie",
        release_year=2023,
        duration_sec=198,
        source_link="/m/marker.html",
        artist_id=uuid.uuid4(),
        album_id=uuid.uuid4(),
    )
    metadata_service.save_metadata(dto)

    by_title = metadata_service.search_by_title(unique_marker, limit=5)
    assert len(by_title) == 1
    assert by_title[0].id == dto.id

    by_artist = metadata_service.search_by_artist(unique_marker, limit=5)
    assert len(by_artist) == 1
    assert by_artist[0].artist_name == dto.artist_name


def test_search_negative_nonexistent_marker(metadata_service):
    """
    3. Негативний тест на пошук в БД:
    Пошук за неіснуючим маркером -> система коректно повертає пустий результат без винятків.
    """
    nonexistent = f"NONEXISTENT_{uuid.uuid4().hex}"

    assert metadata_service.get_metadata(uuid.uuid4()) is None
    assert metadata_service.search_by_title(nonexistent, limit=10) == []
    assert metadata_service.search_by_artist(nonexistent, limit=10) == []
    assert metadata_service.filter_by_genre_and_year("UnknownGenreXYZ", 1800, 1810) == []


def test_full_controller_flow(track_controller):
    """
    4. Інтеграційний тест повного флоу:
    Запит -> TrackController -> TrackMetadataService -> TrackMetadataRepository -> MongoDB -> назад.
    """
    marker = uuid.uuid4().hex[:6]
    req = CreateTrackRequest(
        title=f"Flow Track {marker}",
        artist_name=f"Flow Artist {marker}",
        album_title="Flow Album",
        genre="Electronic",
        release_year=2025,
        duration_sec=210,
    )

    created = track_controller.create_track(req)
    assert created.title == req.title

    search_res = track_controller.search_tracks(artist=marker, limit=5)
    assert search_res["count"] == 1
    assert search_res["items"][0]["id"] == created.id