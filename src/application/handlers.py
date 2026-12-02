from abc import ABC, abstractmethod
from typing import List, Optional
from uuid import UUID
from src.domain.models import (
    CreateTrackDTO,
    TrackMetadataDTO,
    TrackLyricsDTO,
    TrackFullViewDTO,
)


# 1. Output Ports (Інтерфейси CRUD-репозиторіїв)

class ITrackMetadataRepository(ABC):
    """CRUD-порт для метаданих та карток треків"""

    @abstractmethod
    def create(self, dto: TrackMetadataDTO) -> UUID:
        pass

    @abstractmethod
    def bulk_create(self, dtos: List[TrackMetadataDTO]) -> int:
        pass

    @abstractmethod
    def get_by_id(self, track_id: UUID) -> Optional[TrackMetadataDTO]:
        pass

    @abstractmethod
    def find_by_artist(self, artist_name: str, limit: int = 10) -> List[TrackMetadataDTO]:
        pass

    @abstractmethod
    def find_by_title(self, title_query: str, limit: int = 10) -> List[TrackMetadataDTO]:
        pass

    @abstractmethod
    def find_by_genre_and_year(
        self, genre: str, min_year: int, max_year: int, limit: int = 10
    ) -> List[TrackMetadataDTO]:
        pass

    @abstractmethod
    def count_tracks(self) -> int:
        pass

    @abstractmethod
    def update(self, track_id: UUID, dto: TrackMetadataDTO) -> bool:
        pass

    @abstractmethod
    def delete(self, track_id: UUID) -> bool:
        pass


class ITrackLyricsRepository(ABC):
    """CRUD-порт для повнотекстових індексів текстів пісень"""

    @abstractmethod
    def index(self, dto: TrackLyricsDTO) -> None:
        pass

    @abstractmethod
    def get_by_track_id(self, track_id: UUID) -> Optional[TrackLyricsDTO]:
        pass

    @abstractmethod
    def search_by_text(self, text: str) -> List[UUID]:
        pass

    @abstractmethod
    def delete(self, track_id: UUID) -> bool:
        pass


# 2. Доменні сервіси (Business Services)

class TrackMetadataService:
    """Сервіс, відповідальний за метадані (артисти, альбоми, дати)"""

    def __init__(self, metadata_repo: ITrackMetadataRepository):
        self.metadata_repo = metadata_repo

    def save_metadata(self, dto: TrackMetadataDTO) -> UUID:
        return self.metadata_repo.create(dto)

    def save_many_metadata(self, dtos: List[TrackMetadataDTO]) -> int:
        return self.metadata_repo.bulk_create(dtos)

    def get_metadata(self, track_id: UUID) -> Optional[TrackMetadataDTO]:
        return self.metadata_repo.get_by_id(track_id)

    def search_by_artist(self, artist_name: str, limit: int = 10) -> List[TrackMetadataDTO]:
        return self.metadata_repo.find_by_artist(artist_name, limit=limit)

    def search_by_title(self, title_query: str, limit: int = 10) -> List[TrackMetadataDTO]:
        return self.metadata_repo.find_by_title(title_query, limit=limit)

    def filter_by_genre_and_year(
        self, genre: str, min_year: int, max_year: int, limit: int = 10
    ) -> List[TrackMetadataDTO]:
        return self.metadata_repo.find_by_genre_and_year(genre, min_year, max_year, limit=limit)

    def get_total_count(self) -> int:
        return self.metadata_repo.count_tracks()


class TrackLyricsService:
    """Сервіс, відповідальний за роботу з лірикою та текстовим пошуком"""

    def __init__(self, lyrics_repo: ITrackLyricsRepository):
        self.lyrics_repo = lyrics_repo

    def save_lyrics(self, dto: TrackLyricsDTO) -> None:
        self.lyrics_repo.index(dto)

    def get_lyrics(self, track_id: UUID) -> Optional[TrackLyricsDTO]:
        return self.lyrics_repo.get_by_track_id(track_id)

    def search_lyrics(self, text: str) -> List[UUID]:
        return self.lyrics_repo.search_by_text(text)


# 3. Фасад (Facade)

class MusicCatalogFacade:
    """Координує роботу TrackMetadataService та TrackLyricsService"""

    def __init__(self, metadata_service: TrackMetadataService, lyrics_service: TrackLyricsService):
        self.metadata_service = metadata_service
        self.lyrics_service = lyrics_service

    def register_new_track(self, create_dto: CreateTrackDTO) -> UUID:
        pass

    def get_full_track_details(self, track_id: UUID) -> Optional[TrackFullViewDTO]:
        pass

    def search_tracks(self, query: str) -> List[TrackFullViewDTO]:
        pass