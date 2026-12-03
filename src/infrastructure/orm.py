import os
from typing import List, Optional
from uuid import UUID, uuid4

from sqlalchemy import ForeignKey, Integer, String, Text, create_engine, func, select
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship, sessionmaker

from src.domain.models import TrackMetadataDTO


class Base(DeclarativeBase):
    """Базовий клас для всіх ORM-моделей SQLAlchemy."""
    pass


class ArtistORM(Base):
    __tablename__ = "artists"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    name: Mapped[str] = mapped_column(Text, nullable=False)
    genre: Mapped[str] = mapped_column(String(64), nullable=False)

    albums: Mapped[List["AlbumORM"]] = relationship(
        back_populates="artist",
        cascade="all, delete-orphan",
    )


class AlbumORM(Base):
    __tablename__ = "albums"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    artist_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("artists.id", ondelete="CASCADE"),
        nullable=False,
    )
    title: Mapped[str] = mapped_column(Text, nullable=False)
    release_year: Mapped[int] = mapped_column(Integer, nullable=False)

    artist: Mapped["ArtistORM"] = relationship(back_populates="albums")
    tracks: Mapped[List["TrackORM"]] = relationship(
        back_populates="album",
        cascade="all, delete-orphan",
    )


class TrackORM(Base):
    __tablename__ = "tracks"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    album_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("albums.id", ondelete="CASCADE"),
        nullable=False,
    )
    title: Mapped[str] = mapped_column(Text, nullable=False)
    duration_sec: Mapped[int] = mapped_column(Integer, nullable=False)
    source_link: Mapped[Optional[str]] = mapped_column(Text, nullable=True, default="")

    album: Mapped["AlbumORM"] = relationship(back_populates="tracks")


class PostgresORMTrackRepository:
    """
    Вихідний адаптер (Driven Adapter) для PostgreSQL на базі SQLAlchemy ORM.
    Виконує CRUD-операції та пошук через об'єктну модель без сирих SQL-запитів.
    """

    def __init__(self, db_url: Optional[str] = None):
        self.db_url = db_url or os.getenv(
            "POSTGRES_URI",
            "postgresql://postgres:postgres@localhost:5433/postgres",
        )
        self.engine = create_engine(self.db_url, echo=False, future=True)
        self.SessionLocal = sessionmaker(bind=self.engine, expire_on_commit=False)
        Base.metadata.create_all(self.engine)

    @staticmethod
    def _orm_to_dto(track: TrackORM) -> TrackMetadataDTO:
        return TrackMetadataDTO(
            id=UUID(track.id),
            title=track.title,
            artist_name=track.album.artist.name,
            album_title=track.album.title,
            genre=track.album.artist.genre,
            release_year=track.album.release_year,
            duration_sec=track.duration_sec,
            source_link=track.source_link or "",
            artist_id=UUID(track.album.artist.id),
            album_id=UUID(track.album.id),
        )

    def count_tracks(self) -> int:
        with self.SessionLocal() as session:
            return session.scalar(select(func.count(TrackORM.id))) or 0

    def create(self, dto: TrackMetadataDTO) -> UUID:
        artist_id_str = str(dto.artist_id or uuid4())
        album_id_str = str(dto.album_id or uuid4())
        track_id_str = str(dto.id)

        with self.SessionLocal() as session:
            artist = session.get(ArtistORM, artist_id_str)
            if artist is None:
                artist = ArtistORM(id=artist_id_str, name=dto.artist_name, genre=dto.genre)
                session.add(artist)

            album = session.get(AlbumORM, album_id_str)
            if album is None:
                album = AlbumORM(
                    id=album_id_str,
                    artist_id=artist_id_str,
                    title=dto.album_title,
                    release_year=dto.release_year,
                )
                session.add(album)

            track = TrackORM(
                id=track_id_str,
                album_id=album_id_str,
                title=dto.title,
                duration_sec=dto.duration_sec,
                source_link=dto.source_link,
            )
            session.add(track)
            session.commit()
        return dto.id

    def get_by_id(self, track_id: UUID) -> Optional[TrackMetadataDTO]:
        with self.SessionLocal() as session:
            stmt = (
                select(TrackORM)
                .join(TrackORM.album)
                .join(AlbumORM.artist)
                .where(TrackORM.id == str(track_id))
            )
            track = session.scalar(stmt)
            return self._orm_to_dto(track) if track else None

    def find_by_artist(self, artist_name: str, limit: int = 10) -> List[TrackMetadataDTO]:
        with self.SessionLocal() as session:
            stmt = (
                select(TrackORM)
                .join(TrackORM.album)
                .join(AlbumORM.artist)
                .where(ArtistORM.name.ilike(f"%{artist_name}%"))
                .limit(limit)
            )
            tracks = session.scalars(stmt).all()
            return [self._orm_to_dto(t) for t in tracks]

    def update_duration(self, track_id: UUID, new_duration: int) -> bool:
        with self.SessionLocal() as session:
            track = session.get(TrackORM, str(track_id))
            if not track:
                return False
            track.duration_sec = new_duration
            session.commit()
            return True

    def delete(self, track_id: UUID) -> bool:
        with self.SessionLocal() as session:
            track = session.get(TrackORM, str(track_id))
            if not track:
                return False
            session.delete(track)
            session.commit()
            return True