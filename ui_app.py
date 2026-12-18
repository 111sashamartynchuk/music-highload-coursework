import asyncio
from contextlib import asynccontextmanager
from difflib import SequenceMatcher
import json
import os
import re
import time
from typing import Optional
from uuid import UUID, uuid4

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse, StreamingResponse
import psycopg2
from pydantic import BaseModel
from pymongo import MongoClient
import uvicorn

from migrate_db import DatabaseMigrator
from src.application.handlers import TrackMetadataService
from src.domain.models import TrackMetadataDTO
from src.infrastructure.cache import RedisSearchCache
from src.infrastructure.generator import SyntheticTrackGenerator
from src.infrastructure.log_manager import app_logger, log_manager
from src.infrastructure.repositories import (
    ShardedTrackMetadataRepository,
    TrackMetadataRepository,
)
from src.infrastructure.resilience import ResilientShardedWritePipeline

# Ініціалізуємо ланцюжок: Репозиторії -> Черги/CircuitBreaker -> Сервіс -> Генератор
metadata_repo = TrackMetadataRepository()
metadata_service = TrackMetadataService(metadata_repo=metadata_repo)
sharded_repo = ShardedTrackMetadataRepository(num_shards=3)
write_pipeline = ResilientShardedWritePipeline(
    sharded_repo=sharded_repo, max_queue_size=5000, logger=app_logger
)

search_cache = RedisSearchCache(ttl_seconds=300)
db_migrator = DatabaseMigrator()
track_generator = SyntheticTrackGenerator(
    collection=metadata_repo.collection,
    write_pipeline=write_pipeline,
    logger=app_logger,
)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    app_logger.info("Music Catalog запущено (3 шарди + Backpressure + Circuit Breaker + Graceful Shutdown)")
    yield
    # --- GRACEFUL SHUTDOWN ---
    app_logger.warning("Graceful Shutdown: зупинка генератора та дописування/збереження черг...")
    track_generator.stop()
    write_pipeline.graceful_shutdown()
    try:
        metadata_repo.client.close()
        for cli in sharded_repo.shard_clients:
            cli.close()
    except Exception:
        pass
    app_logger.info("Graceful Shutdown завершено коректно.")


app = FastAPI(title="Music Catalog UI — Highload Dashboard", lifespan=lifespan)


class CreateTrackRequest(BaseModel):
    title: str
    artist_name: str
    album_title: str
    genre: str
    release_year: int
    duration_sec: int = 210
    source_link: str = ""


class TrackResponseItem(BaseModel):
    id: str
    title: str
    artist_name: str
    album_title: str
    genre: str
    release_year: int
    duration_sec: int
    source_link: str


class MigrationRequest(BaseModel):
    mode: str = "mongo_to_postgres"
    target_uri: str = ""
    target_db: str = "music_catalog_migrated"
    limit: int = 10000


class LogLevelRequest(BaseModel):
    level: str = "INFO"


class GeneratorRateRequest(BaseModel):
    rate: int = 50


class TrackController:
    """Контролер: приймає запит із UI, викликає сервіс і повертає DTO назад."""

    def __init__(self, service: TrackMetadataService):
        self.service = service

    def _get_collection(self):
        for attr in ("repo", "_repo", "repository", "_repository", "metadata_repo"):
            repo = getattr(self.service, attr, None)
            if repo is not None and hasattr(repo, "collection"):
                return repo.collection
        return metadata_repo.collection

    @staticmethod
    def _dto_to_response(dto: TrackMetadataDTO) -> TrackResponseItem:
        return TrackResponseItem(
            id=str(dto.id),
            title=dto.title,
            artist_name=dto.artist_name,
            album_title=dto.album_title,
            genre=dto.genre,
            release_year=dto.release_year,
            duration_sec=dto.duration_sec,
            source_link=dto.source_link,
        )

    @staticmethod
    def _to_uuid(val) -> Optional[UUID]:
        if not val:
            return None
        try:
            return val if isinstance(val, UUID) else UUID(str(val))
        except Exception:
            return None

    def _search_combined_with_ranking(
            self,
            artist: Optional[str],
            title: Optional[str],
            genre: Optional[str],
            min_year: Optional[int],
            max_year: Optional[int],
            sort_by: str,
            limit: int,
    ):
        """Комбінований пошук (виконавець + назва + жанр + діапазон років) із сортуванням та Fuzzy."""
        collection = self._get_collection()
        query: dict = {}
        and_conditions: list = []
        artist_clean = artist.strip() if artist else ""
        title_clean = title.strip() if title else ""
        genre_clean = genre.strip() if genre else ""

        if artist_clean:
            artist_words = artist_clean.split()
            if len(artist_words) > 1:
                for w in artist_words:
                    and_conditions.append(
                        {"artist.name": {"$regex": re.escape(w), "$options": "i"}}
                    )
            else:
                query["artist.name"] = {"$regex": re.escape(artist_clean), "$options": "i"}

        if title_clean:
            title_words = title_clean.split()
            if len(title_words) > 1:
                for w in title_words:
                    and_conditions.append(
                        {"title": {"$regex": re.escape(w), "$options": "i"}}
                    )
            else:
                query["title"] = {"$regex": re.escape(title_clean), "$options": "i"}

        if and_conditions:
            query["$and"] = and_conditions

        if genre_clean:
            query["artist.genre"] = genre_clean
        if min_year is not None or max_year is not None:
            yr: dict = {}
            if min_year is not None:
                yr["$gte"] = min_year
            if max_year is not None:
                yr["$lte"] = max_year
            query["album.release_year"] = yr

        if not query:
            query = {"artist.genre": "Rock"}
            default_mode = True
        else:
            default_mode = False

        total_matched = collection.count_documents(query)

        mongo_sort = None
        if sort_by == "year_desc":
            mongo_sort = [("album.release_year", -1), ("title", 1)]
        elif sort_by == "year_asc":
            mongo_sort = [("album.release_year", 1), ("title", 1)]
        elif sort_by == "duration_desc":
            mongo_sort = [("duration_sec", -1)]
        elif sort_by == "duration_asc":
            mongo_sort = [("duration_sec", 1)]

        fetch_limit = max(limit * 15, 300) if (title_clean and sort_by == "relevance") else limit
        cursor = collection.find(query)
        if mongo_sort:
            cursor = cursor.sort(mongo_sort)
        docs = list(cursor.limit(fetch_limit))
        is_fuzzy = False

        if not docs and (artist_clean or title_clean):
            fuzzy_query: dict = {}
            if genre_clean:
                fuzzy_query["artist.genre"] = genre_clean
            if "album.release_year" in query:
                fuzzy_query["album.release_year"] = query["album.release_year"]

            if artist_clean:
                artist_words = artist_clean.split()
                exact_artist_filter = (
                    {"$and": [{"artist.name": {"$regex": re.escape(w), "$options": "i"}} for w in artist_words]}
                    if len(artist_words) > 1
                    else {"artist.name": {"$regex": re.escape(artist_clean), "$options": "i"}}
                )
                exact_artists = collection.distinct(
                    "artist.name",
                    exact_artist_filter,
                )
                if exact_artists:
                    fuzzy_query["artist.name"] = {"$in": exact_artists}
                else:
                    all_artists = collection.distinct("artist.name")
                    a_low = artist_clean.lower()
                    matched_artists = [
                        a for a in all_artists
                        if SequenceMatcher(None, a_low, a.lower()).ratio() >= 0.65
                    ]
                    if matched_artists:
                        fuzzy_query["artist.name"] = {"$in": matched_artists}

            if title_clean:
                t_low = title_clean.lower()
                n = 3 if len(t_low) >= 4 else 2
                grams = [re.escape(t_low[i: i + n]) for i in range(max(1, len(t_low) - n + 1))]
                fuzzy_query["title"] = {"$regex": "|".join(set(grams)), "$options": "i"}

            if fuzzy_query:
                docs = list(collection.find(fuzzy_query).limit(500))
                is_fuzzy = True
                total_matched = len(docs)

        dtos = [
            TrackMetadataDTO(
                id=self._to_uuid(d.get("_id")) or uuid4(),
                title=d.get("title", ""),
                artist_name=d.get("artist", {}).get("name", ""),
                album_title=d.get("album", {}).get("title", ""),
                genre=d.get("artist", {}).get("genre", ""),
                release_year=int(d.get("album", {}).get("release_year", 2000)),
                duration_sec=int(d.get("duration_sec", 0)),
                source_link=d.get("source_link", ""),
                artist_id=self._to_uuid(d.get("artist", {}).get("id")),
                album_id=self._to_uuid(d.get("album", {}).get("id")),
            )
            for d in docs
        ]

        if title_clean and sort_by == "relevance":
            q = title_clean.lower()
            q_words = re.findall(r"[a-zа-яіїєґ0-9']+", q)
            q_sorted = " ".join(sorted(q_words))
            word_re = re.compile(rf"\b{re.escape(q)}\b")
            multi_word_res = [re.compile(rf"\b{re.escape(w)}\b") for w in q_words]

            def best_word_similarity(text: str) -> float:
                words = re.findall(r"[a-zа-яіїєґ0-9']+", text)
                best = SequenceMatcher(None, q, text).ratio()
                if len(q_words) > 1 and words:
                    sorted_score = SequenceMatcher(None, q_sorted, " ".join(sorted(words))).ratio()
                    if sorted_score > best:
                        best = sorted_score
                for w in words:
                    score = SequenceMatcher(None, q, w).ratio()
                    if score > best:
                        best = score
                return best

            if is_fuzzy:
                dtos = [d for d in dtos if best_word_similarity(d.title.lower()) >= 0.68]
                total_matched = len(dtos)

            def relevance_key(dto: TrackMetadataDTO):
                t = dto.title.strip().lower()
                if len(q_words) > 1:
                    t_words = re.findall(r"[a-zа-яіїєґ0-9']+", t)
                    t_sorted = " ".join(sorted(t_words))
                    if t_sorted == q_sorted:
                        tier = 0
                    elif all(r.search(t) for r in multi_word_res):
                        tier = 1
                    elif all(w in t for w in q_words):
                        tier = 2
                    else:
                        tier = 3
                    sim = SequenceMatcher(None, q_sorted, t_sorted).ratio()
                    return (tier, -sim, len(t), t)

                if t == q:
                    tier = 0
                elif t.startswith(q):
                    tier = 1
                elif word_re.search(t):
                    tier = 2
                else:
                    tier = 3
                return (tier, -best_word_similarity(t), len(t), t)

            dtos.sort(key=relevance_key)

        if default_mode:
            mode = f"за замовчуванням (жанр Rock, сортування: {sort_by})"
        else:
            active_filters = []
            if artist_clean:
                active_filters.append(f"виконавець='{artist_clean}'")
            if title_clean:
                active_filters.append(f"назва='{title_clean}'")
            if genre_clean:
                active_filters.append(f"жанр='{genre_clean}'")
            if min_year is not None or max_year is not None:
                active_filters.append(f"роки={min_year or '*'}–{max_year or '*'}")
            active_filters.append(f"сорт.={sort_by}")
            prefix = "нечіткий пошук: " if is_fuzzy else "фільтр: "
            mode = prefix + ", ".join(active_filters)

        return dtos[:limit], mode, total_matched

    def search_tracks(
        self,
        artist: Optional[str] = None,
        title: Optional[str] = None,
        genre: Optional[str] = None,
        min_year: Optional[int] = None,
        max_year: Optional[int] = None,
        sort_by: str = "relevance",
        limit: int = 20,
    ) -> dict:
        t0 = time.perf_counter()
        base_key = search_cache.build_cache_key(
            artist=artist, title=title, genre=genre, limit=limit
        )
        cache_key = f"{base_key}|y={min_year or '-'}-{max_year or '-'}|s={sort_by}"
        app_logger.debug(f"GET /api/tracks | key='{cache_key}'")

        cached = search_cache.get(cache_key)
        if cached is not None:
            elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)
            cached["cache_status"] = "CACHE HIT (Redis)"
            cached["cache_key"] = cache_key
            cached["latency_ms"] = elapsed_ms
            cached["redis_stats"] = search_cache.get_stats()
            app_logger.info(
                f"Пошук (CACHE HIT): ключ='{cache_key}', знайдено={cached.get('total_matched', 0)}, затримка={elapsed_ms} мс"
            )
            return cached

        dtos, mode, total_matched = self._search_combined_with_ranking(
            artist=artist,
            title=title,
            genre=genre,
            min_year=min_year,
            max_year=max_year,
            sort_by=sort_by,
            limit=limit,
        )

        items_payload = [self._dto_to_response(d).model_dump() for d in dtos]
        result = {
            "total_in_db": self.service.get_total_count(),
            "total_matched": total_matched,
            "query_mode": mode,
            "count": len(items_payload),
            "items": items_payload,
        }
        search_cache.set(cache_key, result)

        elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)
        result["cache_status"] = "CACHE MISS (MongoDB -> Redis)"
        result["cache_key"] = cache_key
        result["latency_ms"] = elapsed_ms
        result["redis_stats"] = search_cache.get_stats()
        app_logger.info(
            f"Пошук (CACHE MISS): {mode}, всього збігів={total_matched}, затримка={elapsed_ms} мс"
        )
        return result

    def create_track(self, payload: CreateTrackRequest) -> TrackResponseItem:
        dto = TrackMetadataDTO(
            id=uuid4(),
            title=payload.title.strip(),
            artist_name=payload.artist_name.strip(),
            album_title=payload.album_title.strip(),
            genre=payload.genre.strip(),
            release_year=payload.release_year,
            duration_sec=payload.duration_sec,
            source_link=payload.source_link.strip(),
            artist_id=uuid4(),
            album_id=uuid4(),
        )
        created_id: UUID = self.service.save_metadata(dto)
        saved_dto = self.service.get_metadata(created_id)
        if not saved_dto:
            raise HTTPException(status_code=500, detail="Не вдалося прочитати створений запис із БД")
        search_cache.invalidate_all_searches()
        app_logger.info(f"Додано новий трек: '{payload.artist_name} — {payload.title}'; кеш Redis очищено")
        return self._dto_to_response(saved_dto)


track_controller = TrackController(service=metadata_service)


@app.get("/api/health", response_model=dict)
def api_health():
    status = {}
    try:
        cnt = metadata_service.get_total_count()
        status["mongodb"] = {"ok": True, "detail": f"OK ({cnt} треків)"}
    except Exception as exc:
        status["mongodb"] = {"ok": False, "detail": f"DOWN: {exc}"}

    try:
        redis_ok = bool(search_cache.client and search_cache.client.ping())
        status["redis"] = {
            "ok": redis_ok,
            "detail": "OK (TTL=300с)" if redis_ok else "DOWN (Graceful Degradation)",
        }
    except Exception:
        status["redis"] = {"ok": False, "detail": "DOWN (Graceful Degradation)"}

    try:
        pg_dsn = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5433/postgres")
        conn = psycopg2.connect(pg_dsn, connect_timeout=2)
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM tracks;")
            pg_cnt = cur.fetchone()[0]
        conn.close()
        status["postgres"] = {"ok": True, "detail": f"OK ({pg_cnt} треків, 3NF)"}
    except Exception:
        status["postgres"] = {"ok": False, "detail": "DOWN / Недоступний"}

    try:
        rs_uri = os.getenv(
            "MONGO_REPLICA_URI",
            "mongodb://host.docker.internal:27018,host.docker.internal:27019,host.docker.internal:27020/?replicaSet=rs0",
        )
        rs_client = MongoClient(rs_uri, serverSelectionTimeoutMS=1500)
        hello = rs_client.admin.command("hello")
        primary = hello.get("primary", "unknown")
        rs_client.close()
        status["replica_set"] = {"ok": True, "detail": f"Primary: {primary}"}
    except Exception:
        status["replica_set"] = {"ok": False, "detail": "Не запущено / Немає кворуму"}

    return status


# --- ENDPOINTS: GENERATOR + PIPELINE (BACKPRESSURE, CIRCUIT BREAKER, ADMIN ACTIONS) ---

@app.get("/api/generator/stats", response_model=dict)
def api_generator_stats():
    stats = track_generator.get_stats()
    stats["pipeline"] = write_pipeline.get_metrics()
    return stats


@app.post("/api/generator/start", response_model=dict)
def api_generator_start(payload: GeneratorRateRequest):
    stats = track_generator.start(rate=payload.rate)
    stats["pipeline"] = write_pipeline.get_metrics()
    return stats


@app.post("/api/generator/stop", response_model=dict)
def api_generator_stop():
    stats = track_generator.stop()
    stats["pipeline"] = write_pipeline.get_metrics()
    return stats


@app.post("/api/generator/rate", response_model=dict)
def api_generator_rate(payload: GeneratorRateRequest):
    stats = track_generator.set_rate(rate=payload.rate)
    stats["pipeline"] = write_pipeline.get_metrics()
    return stats


@app.post("/api/generator/cleanup", response_model=dict)
def api_generator_cleanup():
    deleted = track_generator.cleanup_synthetic()
    search_cache.invalidate_all_searches()
    stats = track_generator.get_stats()
    stats["pipeline"] = write_pipeline.get_metrics()
    return {"deleted": deleted, "stats": stats}


@app.post("/api/pipeline/clear/{shard_idx}", response_model=dict)
def api_pipeline_clear(shard_idx: int):
    cnt = write_pipeline.admin_clear_queue(shard_idx)
    return {"action": "clear", "shard_idx": shard_idx, "cleared": cnt}


@app.post("/api/pipeline/dump/{shard_idx}", response_model=dict)
def api_pipeline_dump(shard_idx: int):
    res = write_pipeline.admin_dump_queue_to_disk(shard_idx)
    return {"action": "dump", "shard_idx": shard_idx, **res}


@app.post("/api/pipeline/redistribute/{shard_idx}", response_model=dict)
def api_pipeline_redistribute(shard_idx: int):
    res = write_pipeline.admin_redistribute_queue(shard_idx)
    return {"action": "redistribute", "shard_idx": shard_idx, **res}


@app.get("/api/tracks", response_model=dict)
def api_get_tracks(
    artist: Optional[str] = Query(default=None),
    title: Optional[str] = Query(default=None),
    genre: Optional[str] = Query(default=None),
    min_year: Optional[int] = Query(default=None, ge=1900, le=2030),
    max_year: Optional[int] = Query(default=None, ge=1900, le=2030),
    sort_by: str = Query(default="relevance"),
    limit: int = Query(default=25, ge=1, le=100),
):
    return track_controller.search_tracks(
        artist=artist,
        title=title,
        genre=genre,
        min_year=min_year,
        max_year=max_year,
        sort_by=sort_by,
        limit=limit,
    )


@app.post("/api/tracks", response_model=TrackResponseItem, status_code=201)
def api_create_track(payload: CreateTrackRequest):
    return track_controller.create_track(payload)


@app.get("/api/mapreduce", response_model=dict)
def api_mapreduce(
    q: str = Query(default=""),
    min_year: int = Query(default=1975, ge=1900, le=2030),
    max_year: int = Query(default=2024, ge=1900, le=2030),
):
    app_logger.debug(f"Старт MapReduce: q='{q}', роки={min_year}-{max_year}")
    result = sharded_repo.map_reduce_query(query_text=q, min_year=min_year, max_year=max_year)
    app_logger.info(f"MapReduce завершено по 3 шардах: зібрано {result['total_matched']} треків")
    return result


@app.post("/api/cache/clear", response_model=dict)
def api_clear_cache():
    deleted = search_cache.invalidate_all_searches()
    app_logger.warning(f"Користувач вручну очистив кеш пошуку Redis (видалено ключів: {deleted})")
    return {"deleted_keys": deleted, "redis_stats": search_cache.get_stats()}


@app.post("/api/migrate", response_model=dict)
def api_migrate(payload: MigrationRequest):
    lim = payload.limit if payload.limit > 0 else None
    app_logger.info(f"Запуск міграції: mode={payload.mode}, limit={payload.limit}")
    try:
        if payload.mode == "mongo_to_mongo":
            uri = payload.target_uri.strip() or os.getenv("MONGO_URI", "mongodb://localhost:27017/")
            result = db_migrator.migrate_mongo_to_mongo(
                target_mongo_uri=uri,
                target_db=payload.target_db.strip() or "music_catalog_migrated",
                limit=lim,
            )
        else:
            dsn = payload.target_uri.strip() or os.getenv("DATABASE_URL") or None
            result = db_migrator.migrate_mongo_to_postgres(pg_dsn=dsn, limit=lim)
        app_logger.info(
            f"Міграція завершена ({result['status']}): перенесено {result['verified_target_records']} зап. за {result['elapsed_sec']} с"
        )
        return result
    except Exception as exc:
        app_logger.error(f"Помилка міграції ({payload.mode}): {exc}")
        raise HTTPException(status_code=500, detail=f"Помилка міграції: {exc}")


@app.get("/api/logs", response_model=dict)
def api_get_logs(q: str = "", level: str = "ALL", limit: int = 200):
    items = log_manager.search(query=q, level=level, limit=limit)
    return {"active_level": log_manager.get_app_level(), "count": len(items), "items": items}


@app.post("/api/logs/level", response_model=dict)
def api_set_log_level(payload: LogLevelRequest):
    try:
        new_level = log_manager.set_app_level(payload.level)
        app_logger.warning(f"Рівень логування змінено на {new_level}")
        return {"active_level": new_level}
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/logs/clear", response_model=dict)
def api_clear_logs():
    log_manager.clear()
    app_logger.info("Буфер сервісного вікна логів очищено")
    return {"status": "cleared"}


@app.post("/api/logs/test", response_model=dict)
def api_test_logs():
    app_logger.debug("DEBUG: Детальна діагностика — перевірка параметрів пулу з'єднань та ключів кешу")
    app_logger.info("INFO: Штатна операція — сервіси MongoDB, Redis та PostgreSQL активні")
    app_logger.warning("WARNING: Попередження — висока затримка відповіді або порожня вибірка")
    app_logger.error("ERROR: Тестова помилка — імітація збою зовнішнього з'єднання")
    return {"status": "ok", "active_level": log_manager.get_app_level()}


@app.get("/api/logs/stream")
async def api_logs_stream():
    sub = log_manager.subscribe()
    _, queue = sub

    async def event_generator():
        try:
            while True:
                try:
                    entry = await asyncio.wait_for(queue.get(), timeout=15.0)
                    yield f"data: {json.dumps(entry, ensure_ascii=False)}\n\n"
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            log_manager.unsubscribe(sub)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"},
    )


HTML_PAGE = r"""
<!DOCTYPE html>
<html lang="uk">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Music Catalog — Highload Control Center</title>
  <script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.3/dist/chart.umd.min.js"></script>
  <style>
    :root {
      --bg: #0b1020; --surface: #131a2e; --surface-2: #1b2440; --border: #283556;
      --text: #f1f5f9; --muted: #94a3b8; --blue: #3b82f6; --blue-hover: #2563eb;
      --cyan: #06b6d4; --emerald: #10b981; --amber: #f59e0b; --purple: #a855f7; --red: #ef4444;
    }
    * { box-sizing: border-box; }
    body {
      font-family: Inter, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: radial-gradient(circle at top right, #162244 0%, var(--bg) 55%);
      color: var(--text); margin: 0; min-height: 100vh;
    }
    .topbar {
      position: sticky; top: 0; z-index: 40;
      background: rgba(11, 16, 32, 0.9); backdrop-filter: blur(12px);
      border-bottom: 1px solid var(--border); padding: 10px 24px;
    }
    .topbar-inner { max-width: 1180px; margin: 0 auto; display: flex; flex-direction: column; gap: 8px; }
    .brand-row { display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 10px; }
    .brand { display: flex; align-items: center; gap: 10px; }
    .brand-dot { width: 10px; height: 10px; border-radius: 50%; background: var(--emerald); box-shadow: 0 0 12px var(--emerald); }
    .brand h1 {
      margin: 0; font-size: 19px; font-weight: 700;
      background: linear-gradient(90deg, #93c5fd, #67e8f9);
      -webkit-background-clip: text; -webkit-text-fill-color: transparent;
    }
    .brand-sub { font-size: 12px; color: var(--muted); }
    .health-badges { display: flex; gap: 8px; flex-wrap: wrap; }

    .container { max-width: 1180px; margin: 0 auto; padding: 18px 24px 48px; }
    .tabs { display: flex; gap: 8px; flex-wrap: wrap; margin-bottom: 16px; border-bottom: 1px solid var(--border); padding-bottom: 10px; }
    .tab-btn {
      background: transparent; color: var(--muted); border: 1px solid transparent;
      padding: 9px 16px; border-radius: 8px; font-size: 14px; font-weight: 600; cursor: pointer;
    }
    .tab-btn:hover { background: var(--surface); color: var(--text); }
    .tab-btn.active { background: linear-gradient(135deg, #1d4ed8, #0284c7); color: #fff; }
    .tab-pane { display: none; }
    .tab-pane.active { display: block; }

    .panel {
      background: var(--surface); border: 1px solid var(--border);
      border-radius: 12px; padding: 16px 18px; margin-bottom: 16px;
    }
    .panel h3 { margin: 0 0 12px 0; font-size: 16px; color: #e2e8f0; }

    .kpi-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(190px, 1fr)); gap: 12px; margin-bottom: 16px; }
    .kpi-card { background: var(--surface); border: 1px solid var(--border); border-radius: 12px; padding: 13px 15px; }
    .kpi-label { font-size: 11.5px; color: var(--muted); text-transform: uppercase; letter-spacing: 0.04em; }
    .kpi-val { font-size: 21px; font-weight: 700; margin-top: 4px; color: #f8fafc; }
    .kpi-sub { font-size: 12px; color: var(--muted); margin-top: 3px; word-break: break-all; }

    .shard-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(310px, 1fr)); gap: 14px; margin-bottom: 16px; }
    .shard-card { background: #0f172a; border: 1px solid var(--border); border-radius: 12px; padding: 14px; }
    .shard-card.alert { border-color: var(--red); box-shadow: 0 0 16px rgba(239, 68, 68, 0.25); }
    .bar-track { width: 100%; height: 8px; background: #1e293b; border-radius: 999px; overflow: hidden; margin: 8px 0; }
    .bar-fill { height: 100%; background: var(--cyan); transition: width 0.2s ease; }

    .charts-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(420px, 1fr)); gap: 16px; margin-bottom: 16px; }
    .chart-box { position: relative; height: 250px; width: 100%; }

    .row { display: flex; gap: 10px; flex-wrap: wrap; align-items: center; }
    input, select, button { padding: 8px 11px; border-radius: 8px; border: 1px solid var(--border); font-size: 13.5px; font-family: inherit; }
    input, select { background: #0b1224; color: var(--text); outline: none; }
    input:focus, select:focus { border-color: var(--blue); }
    button { background: var(--blue); color: #fff; border: none; cursor: pointer; font-weight: 600; }
    button:hover { background: var(--blue-hover); }
    button.secondary { background: #26324d; color: #e2e8f0; border: 1px solid #354466; }
    button.secondary:hover { background: #334366; }
    button.cyan { background: #0891b2; }
    button.purple { background: #7e22ce; }
    button.amber { background: #d97706; }
    button.danger { background: #dc2626; }
    button.sm { padding: 5px 9px; font-size: 12px; border-radius: 6px; }

    .badge { display: inline-flex; align-items: center; gap: 5px; background: #1e3a8a; color: #bfdbfe; padding: 3px 9px; border-radius: 999px; font-size: 12px; font-weight: 600; }
    .badge.ok { background: rgba(16, 185, 129, 0.16); color: #6ee7b7; border: 1px solid rgba(16, 185, 129, 0.35); }
    .badge.err { background: rgba(239, 68, 68, 0.16); color: #fca5a5; border: 1px solid rgba(239, 68, 68, 0.35); }
    .badge.warn { background: rgba(245, 158, 11, 0.16); color: #fcd34d; border: 1px solid rgba(245, 158, 11, 0.35); }
    .badge.clickable { cursor: pointer; }

    .history-strip { display: flex; gap: 8px; flex-wrap: wrap; align-items: center; margin-top: 10px; }
    .history-chip { display: inline-flex; align-items: center; gap: 6px; background: #0f172a; border: 1px solid var(--border); padding: 4px 10px; border-radius: 999px; font-size: 12px; color: #cbd5e1; cursor: pointer; }

    .table-wrap { overflow-x: auto; border-radius: 12px; border: 1px solid var(--border); background: var(--surface); }
    table { width: 100%; border-collapse: collapse; }
    th, td { padding: 10px 12px; text-align: left; border-bottom: 1px solid #202b47; font-size: 13.5px; }
    th { background: var(--surface-2); color: #cbd5e1; font-size: 12px; text-transform: uppercase; }
    .link-btn { color: #60a5fa; text-decoration: none; font-weight: 600; }
    .artist-link { color: #e2e8f0; cursor: pointer; border-bottom: 1px dashed #475569; }
    mark { background: rgba(250, 204, 21, 0.28); color: #fef08a; padding: 0 2px; border-radius: 3px; }
    .meta-bar { display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 8px; margin: 10px 0; color: var(--muted); font-size: 13.5px; }

    .log-console { background: #070b14; border: 1px solid var(--border); border-radius: 10px; padding: 12px; height: 350px; overflow-y: auto; font-family: Menlo, Consolas, monospace; font-size: 12.5px; line-height: 1.55; margin-top: 12px; }
    .log-line { padding: 3px 4px; border-bottom: 1px solid #111827; word-break: break-word; }
    .log-time { color: #64748b; margin-right: 8px; }
    .log-lvl { font-weight: 700; padding: 1px 6px; border-radius: 4px; margin-right: 8px; font-size: 11px; }
    .lvl-DEBUG { background: #312e81; color: #c4b5fd; }
    .lvl-INFO { background: #064e3b; color: #6ee7b7; }
    .lvl-WARNING { background: #78350f; color: #fcd34d; }
    .lvl-ERROR { background: #7f1d1d; color: #fca5a5; }

    #toastBox { position: fixed; right: 20px; bottom: 20px; z-index: 100; display: flex; flex-direction: column; gap: 8px; }
    .toast { background: #1e293b; color: #f8fafc; border: 1px solid #334155; border-left: 4px solid var(--blue); padding: 10px 14px; border-radius: 8px; font-size: 13px; }
    .toast.ok { border-left-color: var(--emerald); }
    .toast.err { border-left-color: var(--red); }
  </style>
</head>
<body>
  <header class="topbar">
    <div class="topbar-inner">
      <div class="brand-row">
        <div class="brand">
          <span class="brand-dot"></span>
          <div>
            <h1>Music Catalog — Highload Control Center</h1>
            <div class="brand-sub">3 Шарди MongoDB • Backpressure • Circuit Breaker • Replica Set rs0 • Redis • PostgreSQL 3NF</div>
          </div>
        </div>
        <div class="row">
          <span id="topTotalBadge" class="badge">MongoDB: —</span>
          <button class="secondary sm" onclick="loadHealth(true)">Оновити статус</button>
        </div>
      </div>
      <div id="healthBadges" class="health-badges"><span class="badge">Перевірка сервісів...</span></div>
    </div>
  </header>

  <main class="container">
    <nav class="tabs">
      <button class="tab-btn active" onclick="switchTab('catalog', this)">Каталог і пошук</button>
      <button class="tab-btn" onclick="switchTab('generator', this)">Генератор, Черги і Backpressure</button>
      <button class="tab-btn" onclick="switchTab('cluster', this)">MapReduce і Міграція</button>
      <button class="tab-btn" onclick="switchTab('logs', this)">Логи (LIVE SSE)</button>
    </nav>

    <!-- TAB 1: CATALOG & SEARCH -->
    <section id="tab-catalog" class="tab-pane active">
      <div class="kpi-grid">
        <div class="kpi-card" style="border-top: 3px solid var(--emerald);">
          <div class="kpi-label">Статус кешу Redis</div>
          <div style="margin-top: 6px;"><span id="cacheBadge" class="badge ok">Очікування...</span></div>
          <div id="cacheKeyText" class="kpi-sub">Ключ: —</div>
        </div>
        <div class="kpi-card" style="border-top: 3px solid var(--cyan);">
          <div class="kpi-label">Затримка (Latency)</div>
          <div id="cacheLatency" class="kpi-val">— мс</div>
          <div class="kpi-sub">SLA: &lt; 100 мс</div>
        </div>
        <div class="kpi-card" style="border-top: 3px solid var(--blue);">
          <div class="kpi-label">Статистика Redis</div>
          <div id="redisHitsVal" class="kpi-val">—</div>
          <div id="redisStatsText" class="kpi-sub">Ключів: — | Hits: — | Misses: —</div>
        </div>
        <div class="kpi-card" style="display:flex; flex-direction:column; justify-content:space-between;">
          <div class="kpi-label">Керування кешем</div>
          <div class="kpi-sub" style="margin:6px 0;">TTL = 300 с • Автоінвалідація</div>
          <button class="secondary sm" onclick="clearRedisCache()">Очистити кеш Redis</button>
        </div>
      </div>

      <div class="panel">
        <h3>Пошук, фільтрація за роками та сортування</h3>
        <div class="row" style="margin-bottom: 8px;">
          <input id="qArtist" type="text" style="flex:1; min-width:150px;" placeholder="Виконавець (напр. Queen)" onkeydown="onSearchEnter(event)" />
          <input id="qTitle" type="text" style="flex:1; min-width:150px;" placeholder="Назва треку (напр. Love)" onkeydown="onSearchEnter(event)" />
          <select id="qGenre" onchange="loadTracks()">
            <option value="">Усі жанри</option>
            <option value="Rock">Rock</option><option value="Pop">Pop</option>
            <option value="Hip-Hop">Hip-Hop</option><option value="Jazz-Hop">Jazz-Hop</option>
            <option value="Indie">Indie</option><option value="Electronic">Electronic</option>
            <option value="Metal">Metal</option><option value="R&amp;B">R&amp;B</option>
          </select>
        </div>
        <div class="row">
          <label style="font-size:13px; color:var(--muted);">Рік від:</label>
          <input id="qMinYear" type="number" min="1900" max="2030" placeholder="1975" style="width:90px;" onkeydown="onSearchEnter(event)" />
          <label style="font-size:13px; color:var(--muted);">до:</label>
          <input id="qMaxYear" type="number" min="1900" max="2030" placeholder="2024" style="width:90px;" onkeydown="onSearchEnter(event)" />
          <select id="qSortBy" onchange="loadTracks()">
            <option value="relevance">Сортування: за релевантністю</option>
            <option value="year_desc">Спочатку новіші (Рік ↓)</option>
            <option value="year_asc">Спочатку старіші (Рік ↑)</option>
            <option value="duration_desc">Довші треки (Трив. ↓)</option>
            <option value="duration_asc">Коротші треки (Трив. ↑)</option>
          </select>
          <button onclick="loadTracks()">Знайти</button>
          <button class="secondary" onclick="resetFilters()">Скинути</button>
        </div>
        <div id="recentSearches" class="history-strip"><span style="font-size:12px; color:var(--muted);">Останні запити:</span></div>
      </div>

      <div class="panel">
        <details>
          <summary style="cursor:pointer; font-weight:600; color:#93c5fd;">+ Додати новий трек у БД</summary>
          <div class="row" style="margin-top:12px;">
            <input id="cTitle" type="text" placeholder="Назва треку" />
            <input id="cArtist" type="text" placeholder="Виконавець" />
            <input id="cAlbum" type="text" placeholder="Альбом" />
            <select id="cGenre">
              <option value="Rock">Rock</option><option value="Pop">Pop</option>
              <option value="Hip-Hop">Hip-Hop</option><option value="Indie">Indie</option>
              <option value="Electronic">Electronic</option><option value="Metal">Metal</option>
            </select>
            <input id="cYear" type="number" value="2024" style="width:85px;" />
            <input id="cDuration" type="number" value="215" style="width:85px;" />
            <button onclick="createTrack()">Зберегти в БД</button>
          </div>
        </details>
      </div>

      <div class="meta-bar">
        <span id="statusText">Завантаження...</span>
        <span id="totalText"></span>
      </div>

      <div class="table-wrap">
        <table>
          <thead>
            <tr><th>Виконавець</th><th>Назва треку</th><th>Альбом</th><th>Жанр</th><th>Рік</th><th>Тривалість</th><th>Посилання</th></tr>
          </thead>
          <tbody id="tracksBody"></tbody>
        </table>
      </div>
    </section>

    <!-- TAB 2: GENERATOR, QUEUES, BACKPRESSURE & CIRCUIT BREAKER -->
    <section id="tab-generator" class="tab-pane">
      <div class="panel" style="border-color: rgba(6, 182, 212, 0.5);">
        <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:10px; margin-bottom:12px;">
          <h3 style="margin:0;">Генератор потоку (10 – 5 000 док/с) + Backpressure</h3>
          <div class="row">
            <span id="bpBadge" class="badge ok">Backpressure: 100% (Норма)</span>
            <span id="genStatusBadge" class="badge">Зупинено</span>
          </div>
        </div>

        <div class="row" style="margin-bottom:10px;">
          <label style="font-size:13px; color:#cbd5e1;">Цільова швидкість:</label>
          <input id="genRateSlider" type="range" min="10" max="5000" step="10" value="50" style="flex:1; min-width:180px; max-width:320px; padding:0;" oninput="syncGenRate(this.value)" onchange="applyGenRate()" />
          <input id="genRateInput" type="number" min="10" max="5000" step="10" value="50" style="width:90px;" onchange="syncGenRate(this.value); applyGenRate();" />
          <button class="cyan" onclick="startGenerator()">Старт</button>
          <button class="secondary" onclick="stopGenerator()">Стоп</button>
          <button class="secondary" onclick="cleanupGenerator()">Очистити тестові</button>
        </div>

        <div class="row" style="gap:6px;">
          <span style="font-size:12px; color:var(--muted);">Пресети:</span>
          <button class="secondary sm" onclick="setPresetRate(50)">50 док/с</button>
          <button class="secondary sm" onclick="setPresetRate(500)">500 док/с</button>
          <button class="secondary sm" onclick="setPresetRate(1500)">1 500 док/с</button>
          <button class="secondary sm" onclick="setPresetRate(5000)">5 000 док/с</button>
        </div>
      </div>

      <!-- PER-SHARD QUEUES + CIRCUIT BREAKER + ADMIN ACTIONS -->
      <div id="shardGrid" class="shard-grid"></div>

      <div class="kpi-grid">
        <div class="kpi-card">
          <div class="kpi-label">Фактична швидкість</div>
          <div id="kpiGenActual" class="kpi-val" style="color:#67e8f9;">0 док/с</div>
          <div id="kpiGenTarget" class="kpi-sub">Ціль: 50 док/с</div>
        </div>
        <div class="kpi-card">
          <div class="kpi-label">Поставлено в черги</div>
          <div id="kpiGenSaved" class="kpi-val">0</div>
          <div id="kpiGenErrors" class="kpi-sub">Відхилено (overflow): 0</div>
        </div>
        <div class="kpi-card">
          <div class="kpi-label">Основна MongoDB</div>
          <div id="kpiGenTotalDb" class="kpi-val" style="color:#6ee7b7;">—</div>
          <div class="kpi-sub">Колекція track_cards</div>
        </div>
      </div>

      <div class="charts-grid">
        <div class="panel">
          <h3>Live-графік запису генератора (док/с)</h3>
          <div class="chart-box"><canvas id="genChart"></canvas></div>
        </div>
        <div class="panel">
          <h3>Live-графік затримки пошуку (Latency, мс)</h3>
          <div class="chart-box"><canvas id="latencyChart"></canvas></div>
        </div>
      </div>
    </section>

    <!-- TAB 3: MAPREDUCE & MIGRATION -->
    <section id="tab-cluster" class="tab-pane">
      <div class="panel" style="border-color: rgba(59, 130, 246, 0.5);">
        <h3>MapReduce збір та агрегація даних із 3 незалежних шардів (Scatter-Gather)</h3>
        <div class="row">
          <input id="mrQuery" type="text" style="min-width:220px;" placeholder="Ключове слово (напр. Love)" />
          <input id="mrMinYear" type="number" value="1990" style="width:90px;" />
          <input id="mrMaxYear" type="number" value="2024" style="width:90px;" />
          <button onclick="runMapReduce()">Запустити MapReduce по шардах</button>
        </div>
        <div id="mrSummary" style="margin:12px 0; font-size:14px; color:#93c5fd;"></div>
        <div class="table-wrap" style="margin-bottom:14px;">
          <table>
            <thead><tr><th>Жанр</th><th>Знайдено треків</th><th>Середня тривалість</th><th>Опитані шарди</th></tr></thead>
            <tbody id="mrGenreBody"></tbody>
          </table>
        </div>
        <div class="table-wrap">
          <table>
            <thead><tr><th>Шард</th><th>Виконавець</th><th>Назва треку</th><th>Жанр</th><th>Рік</th></tr></thead>
            <tbody id="mrSamplesBody"></tbody>
          </table>
        </div>
      </div>

      <div class="panel" style="border-color: rgba(168, 85, 247, 0.5);">
        <h3>Міграція даних на іншу БД або сервер</h3>
        <div class="row">
          <select id="migMode">
            <option value="mongo_to_postgres">MongoDB (NoSQL) &rarr; PostgreSQL (SQL 3NF)</option>
            <option value="mongo_to_mongo">MongoDB &rarr; Інша БД / сервер MongoDB</option>
          </select>
          <input id="migTargetUri" type="text" style="flex:1; min-width:240px;" placeholder="URI цільової БД (порожньо = за замовчуванням)" />
          <input id="migLimit" type="number" value="10000" style="width:105px;" />
          <button class="purple" onclick="runMigration()">Запустити міграцію</button>
        </div>
        <div id="migResult" style="margin-top:12px; font-size:13.5px; color:#e9d5ff; white-space:pre-line;"></div>
      </div>
    </section>

    <!-- TAB 4: LOGS SSE -->
    <section id="tab-logs" class="tab-pane">
      <div class="panel" style="border-color: rgba(245, 158, 11, 0.5);">
        <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:10px; margin-bottom:12px;">
          <h3 style="margin:0;">Сервісне вікно логів (Real-Time)</h3>
          <div><span id="sseStatus" class="badge ok">LIVE (SSE)</span> <span id="logCountText" style="font-size:12px; color:var(--muted); margin-left:8px;"></span></div>
        </div>
        <div class="row">
          <select id="serverLogLevel" onchange="changeServerLogLevel()">
            <option value="DEBUG">DEBUG</option><option value="INFO" selected>INFO</option>
            <option value="WARNING">WARNING</option><option value="ERROR">ERROR</option>
          </select>
          <input id="logSearchInput" type="text" style="flex:1; min-width:180px;" placeholder="Пошук по логах" oninput="loadLogs()" />
          <select id="logFilterLevel" onchange="loadLogs()">
            <option value="ALL">Усі рівні</option><option value="DEBUG">DEBUG</option>
            <option value="INFO">INFO</option><option value="WARNING">WARNING</option><option value="ERROR">ERROR</option>
          </select>
          <button class="amber" onclick="sendTestLogs()">Тест (D/I/W/E)</button>
          <button class="secondary" onclick="clearLogs()">Очистити</button>
        </div>
        <div id="logConsole" class="log-console"></div>
      </div>
    </section>
  </main>

  <div id="toastBox"></div>

  <script>
    const searchHistory = [];
    let genChart = null, latencyChart = null;

    function showToast(msg, type = "info") {
      const box = document.getElementById("toastBox");
      const el = document.createElement("div");
      el.className = `toast ${type}`;
      el.textContent = msg;
      box.appendChild(el);
      setTimeout(() => el.remove(), 3500);
    }

    function switchTab(name, btn) {
      document.querySelectorAll(".tab-pane").forEach(p => p.classList.remove("active"));
      document.querySelectorAll(".tab-btn").forEach(b => b.classList.remove("active"));
      document.getElementById("tab-" + name).classList.add("active");
      if (btn) btn.classList.add("active");
      if (name === "generator") { if (genChart) genChart.resize(); if (latencyChart) latencyChart.resize(); }
    }

    function escapeHtml(str) {
      return String(str).replace(/[&<>"']/g, s => ({ "&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;" }[s]));
    }

    function highlightText(text, query) {
      const safe = escapeHtml(text);
      const q = (query || "").trim();
      if (!q) return safe;
      try { return safe.replace(new RegExp(`(${q.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")})`, "gi"), "<mark>$1</mark>"); }
      catch (e) { return safe; }
    }

    function initCharts() {
      if (typeof Chart === "undefined") return;
      const g = { color: "rgba(148,163,184,0.14)" }, t = { color: "#94a3b8", font: { size: 11 } };
      genChart = new Chart(document.getElementById("genChart"), {
        type: "line",
        data: {
          labels: [],
          datasets: [
            { label: "Фактична (док/с)", data: [], borderColor: "#06b6d4", backgroundColor: "rgba(6,182,212,0.18)", fill: true, tension: 0.3, pointRadius: 2 },
            { label: "Ефективна (після Backpressure)", data: [], borderColor: "#f59e0b", borderDash: [5,5], fill: false, tension: 0.1, pointRadius: 0 }
          ]
        },
        options: { responsive:true, maintainAspectRatio:false, animation:false, plugins:{ legend:{ labels:{ color:"#cbd5e1", font:{ size:11 } } } }, scales:{ x:{ ticks:t, grid:g }, y:{ beginAtZero:true, ticks:t, grid:g } } }
      });
      latencyChart = new Chart(document.getElementById("latencyChart"), {
        type: "bar",
        data: { labels: [], datasets: [{ label: "Затримка (мс): зелений = Redis HIT, помаранчевий = MongoDB", data: [], backgroundColor: [], borderRadius: 5 }] },
        options: { responsive:true, maintainAspectRatio:false, animation:false, plugins:{ legend:{ labels:{ color:"#cbd5e1", font:{ size:11 } } } }, scales:{ x:{ ticks:t, grid:g }, y:{ beginAtZero:true, ticks:t, grid:g } } }
      });
    }

    function pushGenPoint(actual, eff) {
      if (!genChart) return;
      genChart.data.labels.push(new Date().toLocaleTimeString("uk-UA"));
      genChart.data.datasets[0].data.push(actual);
      genChart.data.datasets[1].data.push(eff);
      if (genChart.data.labels.length > 25) { genChart.data.labels.shift(); genChart.data.datasets[0].data.shift(); genChart.data.datasets[1].data.shift(); }
      genChart.update("none");
    }

    function pushLatencyPoint(label, ms, isHit) {
      if (!latencyChart) return;
      latencyChart.data.labels.push(label);
      latencyChart.data.datasets[0].data.push(ms);
      latencyChart.data.datasets[0].backgroundColor.push(isHit ? "#10b981" : "#f59e0b");
      if (latencyChart.data.labels.length > 14) { latencyChart.data.labels.shift(); latencyChart.data.datasets[0].data.shift(); latencyChart.data.datasets[0].backgroundColor.shift(); }
      latencyChart.update("none");
    }

    function renderPipeline(p) {
      if (!p) return;
      const bp = Math.round((p.backpressure_factor ?? 1) * 100);
      const bpBadge = document.getElementById("bpBadge");
      bpBadge.textContent = bp === 100 ? "Backpressure: 100% (Норма)" : (bp === 0 ? "Backpressure: PAUSE (Черга повна!)" : `Backpressure: ${bp}% (Гальмування)`);
      bpBadge.className = bp === 100 ? "badge ok" : (bp === 0 ? "badge err" : "badge warn");

      const grid = document.getElementById("shardGrid");
      grid.innerHTML = p.shards.map(s => {
        const cb = s.circuit_breaker.state;
        const cbCls = cb === "CLOSED" ? "ok" : (cb === "OPEN" ? "err" : "warn");
        const onlineCls = s.online ? "ok" : "err";
        const barColor = s.fill_pct >= 80 ? "#ef4444" : (s.fill_pct >= 50 ? "#f59e0b" : "#06b6d4");
        const alertHtml = s.overflow_alert
          ? `<div style="margin-top:8px; padding:8px; border-radius:8px; background:rgba(239,68,68,0.14); border:1px solid rgba(239,68,68,0.4); font-size:12px; color:#fca5a5;">
               <strong>Переповнення черги!</strong> Оберіть дію адміністратора:
             </div>`
          : "";
        const showAdmin = s.queue_size > 0 || s.overflow_alert;
        const adminBtns = showAdmin ? `
          <div class="row" style="margin-top:8px; gap:6px;">
            <button class="danger sm" onclick="adminQueueAction('clear', ${s.shard_idx})">Очистити чергу</button>
            <button class="amber sm" onclick="adminQueueAction('dump', ${s.shard_idx})">На диск (JSON)</button>
            <button class="purple sm" onclick="adminQueueAction('redistribute', ${s.shard_idx})">На живі шарди</button>
          </div>` : "";

        return `
          <div class="shard-card ${s.overflow_alert ? 'alert' : ''}">
            <div style="display:flex; justify-content:space-between; align-items:center; gap:6px; flex-wrap:wrap;">
              <strong>${s.shard} (:${27021 + s.shard_idx})</strong>
              <div class="row" style="gap:5px;">
                <span class="badge ${onlineCls}">${s.online ? 'ONLINE' : 'OFFLINE'}</span>
                <span class="badge ${cbCls}">CB: ${cb}</span>
              </div>
            </div>
            <div style="font-size:12.5px; color:#cbd5e1; margin-top:8px;">
              У БД шарди: <strong>${s.db_count >= 0 ? s.db_count.toLocaleString("uk-UA") : 'OFFLINE'}</strong> |
              Записано: <strong>${s.written_session.toLocaleString("uk-UA")}</strong>
            </div>
            <div style="font-size:12.5px; color:var(--muted); margin-top:4px;">
              Черга: <strong style="color:#f8fafc;">${s.queue_size} / ${s.queue_max}</strong> (${s.fill_pct}%)
            </div>
            <div class="bar-track"><div class="bar-fill" style="width:${Math.min(100, s.fill_pct)}%; background:${barColor};"></div></div>
            ${alertHtml}
            ${adminBtns}
          </div>`;
      }).join("");
    }

    async function adminQueueAction(action, shardIdx) {
      const res = await fetch(`/api/pipeline/${action}/${shardIdx}`, { method: "POST" });
      const data = await res.json();
      if (action === "clear") showToast(`Чергу shard_${shardIdx} очищено (${data.cleared} док.)`, "ok");
      else if (action === "dump") showToast(`Вивантажено ${data.count} док. у ${data.file}`, "ok");
      else showToast(`Перерозподілено ${data.redistributed} док. на ${data.targets.join(", ")}`, "ok");
      loadGeneratorStats();
    }

    function renderGenStats(s) {
      const badge = document.getElementById("genStatusBadge");
      badge.textContent = s.running ? `ПРАЦЮЄ (${s.actual_rate} док/с)` : "Зупинено";
      badge.className = s.running ? "badge ok" : "badge";
      document.getElementById("kpiGenActual").textContent = `${s.actual_rate} док/с`;
      document.getElementById("kpiGenTarget").textContent = `Ціль: ${s.target_rate} | Ефект.: ${s.effective_rate} док/с`;
      document.getElementById("kpiGenSaved").textContent = s.total_saved.toLocaleString("uk-UA");
      document.getElementById("kpiGenErrors").textContent = `Відхилено (overflow): ${s.dropped_backpressure}`;
      if (s.total_in_db >= 0) {
        const f = s.total_in_db.toLocaleString("uk-UA");
        document.getElementById("kpiGenTotalDb").textContent = f;
        document.getElementById("topTotalBadge").textContent = `MongoDB: ${f} треків`;
      }
      pushGenPoint(s.running ? s.actual_rate : 0, s.running ? s.effective_rate : 0);
      if (s.pipeline) renderPipeline(s.pipeline);
    }

    async function loadGeneratorStats() { try { renderGenStats(await (await fetch("/api/generator/stats")).json()); } catch (e) {} }
    function syncGenRate(val) { document.getElementById("genRateSlider").value = val; document.getElementById("genRateInput").value = val; }
    function setPresetRate(val) { syncGenRate(val); applyGenRate(); }
    async function startGenerator() {
      const rate = parseInt(document.getElementById("genRateInput").value || "50", 10);
      renderGenStats(await (await fetch("/api/generator/start", { method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({ rate }) })).json());
      showToast(`Генератор запущено (${rate} док/с)`, "ok");
    }
    async function stopGenerator() {
      renderGenStats(await (await fetch("/api/generator/stop", { method:"POST" })).json());
      showToast("Генератор зупинено");
    }
    async function applyGenRate() {
      const rate = parseInt(document.getElementById("genRateInput").value || "50", 10);
      renderGenStats(await (await fetch("/api/generator/rate", { method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({ rate }) })).json());
    }
    async function cleanupGenerator() {
      const data = await (await fetch("/api/generator/cleanup", { method:"POST" })).json();
      renderGenStats(data.stats);
      showToast(`Видалено синтетичних записів: ${data.deleted}`, "ok");
    }

    async function loadHealth(notify = false) {
      try {
        const h = await (await fetch("/api/health")).json();
        const labels = { mongodb:"MongoDB", redis:"Redis", postgres:"PostgreSQL", replica_set:"Replica Set rs0" };
        document.getElementById("healthBadges").innerHTML = Object.entries(labels).map(([k, title]) => {
          const item = h[k] || { ok:false, detail:"N/A" };
          return `<span class="badge ${item.ok ? 'ok' : 'err'}">${title}: ${escapeHtml(item.detail)}</span>`;
        }).join("");
        if (notify) showToast("Статус оновлено", "ok");
      } catch (e) {}
    }

    function recordSearchHistory(artist, title, genre, minY, maxY, count) {
      const label = [artist, title, genre, (minY || maxY) ? `${minY||'*'}-${maxY||'*'}` : ""].filter(Boolean).join(" • ") || "Rock";
      searchHistory.unshift({ artist, title, genre, minY, maxY, label, count });
      if (searchHistory.length > 8) searchHistory.pop();
      document.getElementById("recentSearches").innerHTML = `<span style="font-size:12px; color:var(--muted);">Останні запити:</span>` +
        searchHistory.map((h, i) => `<span class="history-chip" onclick="replaySearch(${i})">${escapeHtml(h.label)} <span class="badge ${h.count>0?'ok':'warn'}" style="padding:1px 6px;font-size:11px;">${h.count>0?h.count:'Пусто'}</span></span>`).join("");
    }
    function replaySearch(i) {
      const h = searchHistory[i]; if (!h) return;
      document.getElementById("qArtist").value = h.artist || "";
      document.getElementById("qTitle").value = h.title || "";
      document.getElementById("qGenre").value = h.genre || "";
      document.getElementById("qMinYear").value = h.minY || "";
      document.getElementById("qMaxYear").value = h.maxY || "";
      loadTracks();
    }
    function filterByArtist(name) { document.getElementById("qArtist").value = name; document.getElementById("qTitle").value = ""; loadTracks(); }
    function filterByGenre(genre) { document.getElementById("qGenre").value = genre; loadTracks(); }
    function onSearchEnter(e) { if (e.key === "Enter") loadTracks(); }

    async function loadTracks() {
      const artist = document.getElementById("qArtist").value;
      const title = document.getElementById("qTitle").value;
      const genre = document.getElementById("qGenre").value;
      const minY = document.getElementById("qMinYear").value;
      const maxY = document.getElementById("qMaxYear").value;
      const sortBy = document.getElementById("qSortBy").value;
      const params = new URLSearchParams({ limit: "25", sort_by: sortBy });
      if (artist) params.set("artist", artist);
      if (title) params.set("title", title);
      if (genre) params.set("genre", genre);
      if (minY) params.set("min_year", minY);
      if (maxY) params.set("max_year", maxY);

      const res = await fetch("/api/tracks?" + params.toString());
      if (!res.ok) { showToast("Помилка пошуку", "err"); return; }
      const data = await res.json();
      const isHit = (data.cache_status || "").includes("HIT");

      const badge = document.getElementById("cacheBadge");
      badge.textContent = data.cache_status || "N/A";
      badge.className = isHit ? "badge ok" : "badge warn";
      document.getElementById("cacheLatency").textContent = `${data.latency_ms} мс`;
      document.getElementById("cacheKeyText").textContent = `Ключ: ${data.cache_key}`;
      if (data.redis_stats && data.redis_stats.connected) {
        const hits = data.redis_stats.keyspace_hits || 0, misses = data.redis_stats.keyspace_misses || 0;
        const ratio = hits + misses > 0 ? Math.round((hits / (hits + misses)) * 100) : 0;
        document.getElementById("redisHitsVal").textContent = `${ratio}% HIT`;
        document.getElementById("redisStatsText").textContent = `Ключів: ${data.redis_stats.cached_queries} | Hits: ${hits} | Misses: ${misses}`;
      }

      document.getElementById("statusText").textContent = `Режим: ${data.query_mode} | Показано: ${data.count} із ${data.total_matched.toLocaleString("uk-UA")} знайдених`;
      document.getElementById("totalText").textContent = `Усього в БД: ${data.total_in_db.toLocaleString("uk-UA")}`;
      pushLatencyPoint(([artist, title, genre].filter(Boolean).join("/") || "Rock").slice(0, 14), data.latency_ms, isHit);
      recordSearchHistory(artist, title, genre, minY, maxY, data.total_matched);

      const tbody = document.getElementById("tracksBody");
      tbody.innerHTML = "";
      if (!data.items.length) {
        tbody.innerHTML = `<tr><td colspan="7" style="text-align:center; color:var(--muted); padding:24px;">Записів не знайдено</td></tr>`;
        return;
      }
      for (const item of data.items) {
        const rawLink = (item.source_link || "").trim();
        const linkHtml = rawLink
          ? `<a href="${escapeHtml(rawLink.startsWith('http') ? rawLink : 'https://www.lyricsfreak.com/' + rawLink.replace(/^\//,''))}" target="_blank" class="link-btn">Відкрити ↗</a>`
          : `<span style="color:#64748b;">—</span>`;
        const tr = document.createElement("tr");
        const safeA = escapeHtml(item.artist_name).replace(/'/g, "\\'");
        const safeG = escapeHtml(item.genre).replace(/'/g, "\\'");
        tr.innerHTML = `
          <td><span class="artist-link" onclick="filterByArtist('${safeA}')">${highlightText(item.artist_name, artist)}</span></td>
          <td><strong>${highlightText(item.title, title)}</strong></td>
          <td style="color:#cbd5e1;">${escapeHtml(item.album_title)}</td>
          <td><span class="badge clickable" onclick="filterByGenre('${safeG}')">${escapeHtml(item.genre)}</span></td>
          <td>${item.release_year}</td>
          <td>${item.duration_sec} с</td>
          <td>${linkHtml}</td>`;
        tbody.appendChild(tr);
      }
    }

    async function createTrack() {
      const payload = {
        title: document.getElementById("cTitle").value.trim(),
        artist_name: document.getElementById("cArtist").value.trim(),
        album_title: document.getElementById("cAlbum").value.trim(),
        genre: document.getElementById("cGenre").value,
        release_year: parseInt(document.getElementById("cYear").value || "2024", 10),
        duration_sec: parseInt(document.getElementById("cDuration").value || "215", 10)
      };
      if (!payload.title || !payload.artist_name || !payload.album_title) { showToast("Заповніть усі поля", "err"); return; }
      const res = await fetch("/api/tracks", { method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify(payload) });
      if (res.ok) { showToast("Трек збережено у MongoDB", "ok"); loadTracks(); loadHealth(); }
    }

    async function clearRedisCache() {
      const d = await (await fetch("/api/cache/clear", { method:"POST" })).json();
      showToast(`Кеш Redis очищено (${d.deleted_keys} ключів)`, "ok");
      loadTracks();
    }

    function resetFilters() {
      ["qArtist","qTitle","qGenre","qMinYear","qMaxYear"].forEach(id => document.getElementById(id).value = "");
      document.getElementById("qSortBy").value = "relevance";
      loadTracks();
    }

    async function runMapReduce() {
      const q = document.getElementById("mrQuery").value;
      const minYear = document.getElementById("mrMinYear").value || "1975";
      const maxYear = document.getElementById("mrMaxYear").value || "2024";
      const data = await (await fetch(`/api/mapreduce?q=${encodeURIComponent(q)}&min_year=${minYear}&max_year=${maxYear}`)).json();
      const perShard = data.shard_breakdown.map(s => `${s.shard}: ${s.online ? s.matched_docs : 'OFFLINE'}`).join(" | ");
      document.getElementById("mrSummary").textContent = `Запит: "${data.query}" (${data.year_range}) | Зібрано: ${data.total_matched} (${perShard})`;
      document.getElementById("mrGenreBody").innerHTML = data.reduced_by_genre.map(r =>
        `<tr><td><span class="badge">${escapeHtml(r.genre)}</span></td><td><strong>${r.total_tracks}</strong></td><td>${r.avg_duration_sec} с</td><td>${escapeHtml(r.shards.join(", "))}</td></tr>`
      ).join("");
      document.getElementById("mrSamplesBody").innerHTML = data.sample_tracks.map(i =>
        `<tr><td><span class="badge">${escapeHtml(i.shard)}</span></td><td>${escapeHtml(i.artist_name)}</td><td><strong>${escapeHtml(i.title)}</strong></td><td>${escapeHtml(i.genre)}</td><td>${i.release_year}</td></tr>`
      ).join("");
    }

    async function runMigration() {
      const body = { mode: document.getElementById("migMode").value, target_uri: document.getElementById("migTargetUri").value, limit: parseInt(document.getElementById("migLimit").value || "10000", 10) };
      document.getElementById("migResult").textContent = "Виконується міграція...";
      const res = await fetch("/api/migrate", { method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify(body) });
      const data = await res.json();
      if (!res.ok) { document.getElementById("migResult").textContent = "Помилка: " + data.detail; return; }
      document.getElementById("migResult").textContent = `Статус: ${data.status} | Перенесено: ${data.verified_target_records} зап. за ${data.elapsed_sec} с`;
      loadHealth();
    }

    function renderLogLine(e) {
      const d = document.createElement("div"); d.className = "log-line";
      d.innerHTML = `<span class="log-time">[${escapeHtml(e.timestamp)}]</span><span class="log-lvl lvl-${escapeHtml(e.level)}">${escapeHtml(e.level)}</span><span>${escapeHtml(e.message)}</span>`;
      return d;
    }
    async function loadLogs() {
      const q = document.getElementById("logSearchInput").value, level = document.getElementById("logFilterLevel").value;
      const data = await (await fetch(`/api/logs?q=${encodeURIComponent(q)}&level=${level}&limit=200`)).json();
      document.getElementById("serverLogLevel").value = data.active_level;
      document.getElementById("logCountText").textContent = `Записів: ${data.count}`;
      const box = document.getElementById("logConsole"); box.innerHTML = "";
      data.items.forEach(e => box.appendChild(renderLogLine(e))); box.scrollTop = box.scrollHeight;
    }
    async function changeServerLogLevel() {
      await fetch("/api/logs/level", { method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify({ level: document.getElementById("serverLogLevel").value }) });
    }
    async function sendTestLogs() { await fetch("/api/logs/test", { method:"POST" }); }
    async function clearLogs() { await fetch("/api/logs/clear", { method:"POST" }); loadLogs(); }
    function connectLogStream() {
      const es = new EventSource("/api/logs/stream");
      es.onmessage = (ev) => {
        const box = document.getElementById("logConsole");
        box.appendChild(renderLogLine(JSON.parse(ev.data)));
        box.scrollTop = box.scrollHeight;
      };
    }

    initCharts();
    loadGeneratorStats(); setInterval(loadGeneratorStats, 1000);
    loadHealth(); setInterval(loadHealth, 5000);
    loadLogs(); connectLogStream();
    loadTracks(); runMapReduce();
  </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
def index():
    return HTML_PAGE


if __name__ == "__main__":
    port = int(os.getenv("PORT", "8000"))
    uvicorn.run("ui_app:app", host="0.0.0.0", port=port, reload=False)