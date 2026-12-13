import asyncio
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

app = FastAPI(title="Music Catalog UI — Highload Dashboard")

# Ініціалізуємо ланцюжок: Репозиторій -> Сервіс -> Контролер
metadata_repo = TrackMetadataRepository()
metadata_service = TrackMetadataService(metadata_repo=metadata_repo)
sharded_repo = ShardedTrackMetadataRepository(num_shards=3)

search_cache = RedisSearchCache(ttl_seconds=300)
db_migrator = DatabaseMigrator()
track_generator = SyntheticTrackGenerator(
    collection=metadata_repo.collection, logger=app_logger
)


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
        limit: int,
    ):
        """Комбінований пошук (виконавець + назва + жанр) із ранжуванням та нечітким пошуком (Fuzzy)."""
        query: dict = {}
        artist_clean = artist.strip() if artist else ""
        title_clean = title.strip() if title else ""
        genre_clean = genre.strip() if genre else ""

        if artist_clean:
            query["artist.name"] = {"$regex": re.escape(artist_clean), "$options": "i"}
        if title_clean:
            query["title"] = {"$regex": re.escape(title_clean), "$options": "i"}
        if genre_clean:
            query["artist.genre"] = genre_clean

        if not query:
            dtos = self.service.filter_by_genre_and_year("Rock", 1975, 2024, limit=limit)
            return dtos, "за замовчуванням (жанр Rock, перші 25 записів)"

        fetch_limit = max(limit * 15, 300) if title_clean else limit
        docs = list(metadata_repo.collection.find(query).limit(fetch_limit))
        is_fuzzy = False

        if not docs and (artist_clean or title_clean):
            fuzzy_query: dict = {}
            if genre_clean:
                fuzzy_query["artist.genre"] = genre_clean

            if artist_clean:
                exact_artists = metadata_repo.collection.distinct(
                    "artist.name",
                    {"artist.name": {"$regex": re.escape(artist_clean), "$options": "i"}},
                )
                if exact_artists:
                    fuzzy_query["artist.name"] = {"$in": exact_artists}
                else:
                    all_artists = metadata_repo.collection.distinct("artist.name")
                    a_low = artist_clean.lower()
                    matched_artists = [
                        a
                        for a in all_artists
                        if SequenceMatcher(None, a_low, a.lower()).ratio() >= 0.65
                    ]
                    if matched_artists:
                        fuzzy_query["artist.name"] = {"$in": matched_artists}

            if title_clean:
                t_low = title_clean.lower()
                n = 3 if len(t_low) >= 4 else 2
                grams = [
                    re.escape(t_low[i : i + n])
                    for i in range(max(1, len(t_low) - n + 1))
                ]
                fuzzy_query["title"] = {"$regex": "|".join(set(grams)), "$options": "i"}

            if fuzzy_query:
                docs = list(metadata_repo.collection.find(fuzzy_query).limit(500))
                is_fuzzy = True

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

        if title_clean:
            q = title_clean.lower()
            word_re = re.compile(rf"\b{re.escape(q)}\b")

            def best_word_similarity(text: str) -> float:
                words = re.findall(r"[a-zа-яіїєґ0-9']+", text)
                best = SequenceMatcher(None, q, text).ratio()
                for w in words:
                    score = SequenceMatcher(None, q, w).ratio()
                    if score > best:
                        best = score
                return best

            if is_fuzzy:
                dtos = [
                    d for d in dtos if best_word_similarity(d.title.lower()) >= 0.68
                ]

            def relevance_key(dto: TrackMetadataDTO):
                t = dto.title.strip().lower()
                if t == q:
                    tier = 0
                elif t.startswith(q):
                    tier = 1
                elif word_re.search(t):
                    tier = 2
                else:
                    tier = 3
                sim = best_word_similarity(t)
                return (tier, -sim, len(t), t)

            dtos.sort(key=relevance_key)

        active_filters = []
        if artist_clean:
            active_filters.append(f"виконавець='{artist_clean}'")
        if title_clean:
            active_filters.append(f"назва='{title_clean}' (за релевантністю)")
        if genre_clean:
            active_filters.append(f"жанр='{genre_clean}'")

        prefix = (
            "нечіткий пошук (виправлення помилок): "
            if is_fuzzy
            else "комбінований пошук: "
        )
        mode = prefix + ", ".join(active_filters)
        return dtos[:limit], mode

    def search_tracks(
        self,
        artist: Optional[str] = None,
        title: Optional[str] = None,
        genre: Optional[str] = None,
        limit: int = 20,
    ) -> dict:
        t0 = time.perf_counter()
        cache_key = search_cache.build_cache_key(
            artist=artist, title=title, genre=genre, limit=limit
        )
        app_logger.debug(
            f"GET /api/tracks | artist='{artist}', title='{title}', genre='{genre}', key='{cache_key}'"
        )

        cached = search_cache.get(cache_key)
        if cached is not None:
            elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)
            cached["cache_status"] = "CACHE HIT (Redis)"
            cached["cache_key"] = cache_key
            cached["latency_ms"] = elapsed_ms
            cached["redis_stats"] = search_cache.get_stats()

            items_count = len(cached.get("items", []))
            app_logger.info(
                f"Пошук (CACHE HIT): ключ='{cache_key}', знайдено={items_count}, затримка={elapsed_ms} мс"
            )
            if items_count == 0:
                app_logger.warning(
                    f"Пошук не дав результатів: artist='{artist}', title='{title}', genre='{genre}'"
                )
            return cached

        dtos, mode = self._search_combined_with_ranking(
            artist=artist, title=title, genre=genre, limit=limit
        )

        items_payload = [self._dto_to_response(d).model_dump() for d in dtos]
        result = {
            "total_in_db": self.service.get_total_count(),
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
            f"Пошук (CACHE MISS -> MongoDB): режим='{mode}', знайдено={len(items_payload)}, затримка={elapsed_ms} мс"
        )
        if not items_payload:
            app_logger.warning(
                f"Пошук не дав результатів: artist='{artist}', title='{title}', genre='{genre}'"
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
            app_logger.error(f"Не вдалося прочитати створений запис із БД: id={created_id}")
            raise HTTPException(
                status_code=500, detail="Не вдалося прочитати створений запис із БД"
            )
        search_cache.invalidate_all_searches()
        app_logger.info(
            f"Додано новий трек: '{payload.artist_name.strip()} — {payload.title.strip()}' "
            f"({payload.genre.strip()}, {payload.release_year}); кеш Redis очищено"
        )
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
        pg_dsn = os.getenv(
            "DATABASE_URL", "postgresql://postgres:postgres@localhost:5433/postgres"
        )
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


@app.get("/api/generator/stats", response_model=dict)
def api_generator_stats():
    return track_generator.get_stats()


@app.post("/api/generator/start", response_model=dict)
def api_generator_start(payload: GeneratorRateRequest):
    return track_generator.start(rate=payload.rate)


@app.post("/api/generator/stop", response_model=dict)
def api_generator_stop():
    return track_generator.stop()


@app.post("/api/generator/rate", response_model=dict)
def api_generator_rate(payload: GeneratorRateRequest):
    return track_generator.set_rate(rate=payload.rate)


@app.post("/api/generator/cleanup", response_model=dict)
def api_generator_cleanup():
    deleted = track_generator.cleanup_synthetic()
    search_cache.invalidate_all_searches()
    return {"deleted": deleted, "stats": track_generator.get_stats()}


@app.get("/api/tracks", response_model=dict)
def api_get_tracks(
    artist: Optional[str] = Query(default=None),
    title: Optional[str] = Query(default=None),
    genre: Optional[str] = Query(default=None),
    limit: int = Query(default=20, ge=1, le=100),
):
    return track_controller.search_tracks(
        artist=artist, title=title, genre=genre, limit=limit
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
    result = sharded_repo.map_reduce_query(
        query_text=q, min_year=min_year, max_year=max_year
    )
    app_logger.info(
        f"MapReduce завершено по 3 шардах: зібрано {result['total_matched']} треків"
    )
    return result


@app.post("/api/cache/clear", response_model=dict)
def api_clear_cache():
    deleted = search_cache.invalidate_all_searches()
    app_logger.warning(
        f"Користувач вручну очистив кеш пошуку Redis (видалено ключів: {deleted})"
    )
    return {"deleted_keys": deleted, "redis_stats": search_cache.get_stats()}


@app.post("/api/migrate", response_model=dict)
def api_migrate(payload: MigrationRequest):
    lim = payload.limit if payload.limit > 0 else None
    app_logger.info(f"Запуск міграції: mode={payload.mode}, limit={payload.limit}")
    try:
        if payload.mode == "mongo_to_mongo":
            uri = payload.target_uri.strip() or os.getenv(
                "MONGO_URI", "mongodb://localhost:27017/"
            )
            result = db_migrator.migrate_mongo_to_mongo(
                target_mongo_uri=uri,
                target_db=payload.target_db.strip() or "music_catalog_migrated",
                limit=lim,
            )
        else:
            dsn = payload.target_uri.strip() or os.getenv("DATABASE_URL") or None
            result = db_migrator.migrate_mongo_to_postgres(pg_dsn=dsn, limit=lim)

        app_logger.info(
            f"Міграція завершена ({result['status']}): перенесено "
            f"{result['verified_target_records']} записів за {result['elapsed_sec']} с"
        )
        return result
    except Exception as exc:
        app_logger.error(f"Помилка міграції ({payload.mode}): {exc}")
        raise HTTPException(status_code=500, detail=f"Помилка міграції: {exc}")


@app.get("/api/logs", response_model=dict)
def api_get_logs(q: str = "", level: str = "ALL", limit: int = 200):
    items = log_manager.search(query=q, level=level, limit=limit)
    return {
        "active_level": log_manager.get_app_level(),
        "count": len(items),
        "items": items,
    }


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
    app_logger.debug(
        "DEBUG: Детальна діагностика — перевірка параметрів пулу з'єднань та ключів кешу"
    )
    app_logger.info(
        "INFO: Штатна операція — сервіси MongoDB, Redis та PostgreSQL активні"
    )
    app_logger.warning(
        "WARNING: Попередження — висока затримка відповіді або порожня вибірка"
    )
    app_logger.error(
        "ERROR: Тестова помилка — імітація збою зовнішнього з'єднання"
    )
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
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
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
      --bg: #0b1020;
      --surface: #131a2e;
      --surface-2: #1b2440;
      --border: #283556;
      --text: #f1f5f9;
      --muted: #94a3b8;
      --blue: #3b82f6;
      --blue-hover: #2563eb;
      --cyan: #06b6d4;
      --emerald: #10b981;
      --amber: #f59e0b;
      --purple: #a855f7;
      --red: #ef4444;
    }

    * { box-sizing: border-box; }
    body {
      font-family: Inter, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: radial-gradient(circle at top right, #162244 0%, var(--bg) 55%);
      color: var(--text);
      margin: 0;
      min-height: 100vh;
    }

    /* Sticky top bar */
    .topbar {
      position: sticky;
      top: 0;
      z-index: 40;
      background: rgba(11, 16, 32, 0.88);
      backdrop-filter: blur(12px);
      border-bottom: 1px solid var(--border);
      padding: 12px 24px;
    }
    .topbar-inner {
      max-width: 1180px;
      margin: 0 auto;
      display: flex;
      flex-direction: column;
      gap: 10px;
    }
    .brand-row {
      display: flex;
      justify-content: space-between;
      align-items: center;
      flex-wrap: wrap;
      gap: 12px;
    }
    .brand {
      display: flex;
      align-items: center;
      gap: 10px;
    }
    .brand-dot {
      width: 10px;
      height: 10px;
      border-radius: 50%;
      background: var(--emerald);
      box-shadow: 0 0 12px var(--emerald);
    }
    .brand h1 {
      margin: 0;
      font-size: 20px;
      font-weight: 700;
      letter-spacing: -0.02em;
      background: linear-gradient(90deg, #93c5fd, #67e8f9);
      -webkit-background-clip: text;
      -webkit-text-fill-color: transparent;
    }
    .brand-sub {
      font-size: 12px;
      color: var(--muted);
    }

    .health-row {
      display: flex;
      justify-content: space-between;
      align-items: center;
      flex-wrap: wrap;
      gap: 8px;
    }
    .health-badges {
      display: flex;
      gap: 8px;
      flex-wrap: wrap;
    }

    .container {
      max-width: 1180px;
      margin: 0 auto;
      padding: 20px 24px 48px;
    }

    /* Tabs */
    .tabs {
      display: flex;
      gap: 8px;
      flex-wrap: wrap;
      margin-bottom: 18px;
      border-bottom: 1px solid var(--border);
      padding-bottom: 10px;
    }
    .tab-btn {
      background: transparent;
      color: var(--muted);
      border: 1px solid transparent;
      padding: 9px 16px;
      border-radius: 8px;
      font-size: 14px;
      font-weight: 600;
      cursor: pointer;
      transition: all 0.18s ease;
    }
    .tab-btn:hover {
      background: var(--surface);
      color: var(--text);
    }
    .tab-btn.active {
      background: linear-gradient(135deg, #1d4ed8, #0284c7);
      color: #fff;
      box-shadow: 0 4px 14px rgba(37, 99, 235, 0.35);
    }
    .tab-pane { display: none; }
    .tab-pane.active { display: block; animation: fadeIn 0.2s ease; }
    @keyframes fadeIn { from { opacity: 0; transform: translateY(4px); } to { opacity: 1; transform: translateY(0); } }

    /* Cards & Panels */
    .panel {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 16px 18px;
      margin-bottom: 16px;
      box-shadow: 0 6px 20px rgba(0, 0, 0, 0.22);
    }
    .panel h3 {
      margin: 0 0 12px 0;
      font-size: 16px;
      font-weight: 700;
      color: #e2e8f0;
    }

    .kpi-grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(195px, 1fr));
      gap: 12px;
      margin-bottom: 16px;
    }
    .kpi-card {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 14px 16px;
    }
    .kpi-label {
      font-size: 12px;
      color: var(--muted);
      text-transform: uppercase;
      letter-spacing: 0.04em;
    }
    .kpi-val {
      font-size: 22px;
      font-weight: 700;
      margin-top: 4px;
      color: #f8fafc;
    }
    .kpi-sub {
      font-size: 12px;
      color: var(--muted);
      margin-top: 3px;
      word-break: break-all;
    }

    .charts-grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(420px, 1fr));
      gap: 16px;
      margin-bottom: 16px;
    }
    .chart-box {
      position: relative;
      height: 270px;
      width: 100%;
    }

    .row { display: flex; gap: 10px; flex-wrap: wrap; align-items: center; }
    input, select, button {
      padding: 9px 12px;
      border-radius: 8px;
      border: 1px solid var(--border);
      font-size: 14px;
      font-family: inherit;
    }
    input, select {
      background: #0b1224;
      color: var(--text);
      outline: none;
    }
    input:focus, select:focus {
      border-color: var(--blue);
      box-shadow: 0 0 0 2px rgba(59, 130, 246, 0.2);
    }
    button {
      background: var(--blue);
      color: #fff;
      border: none;
      cursor: pointer;
      font-weight: 600;
      transition: background 0.15s ease, transform 0.08s ease;
    }
    button:hover { background: var(--blue-hover); }
    button:active { transform: scale(0.98); }
    button.secondary { background: #26324d; color: #e2e8f0; border: 1px solid #354466; }
    button.secondary:hover { background: #334366; }
    button.cyan { background: #0891b2; }
    button.cyan:hover { background: #0e7490; }
    button.purple { background: #7e22ce; }
    button.purple:hover { background: #6b21a8; }
    button.amber { background: #d97706; }
    button.amber:hover { background: #b45309; }
    button.sm { padding: 5px 10px; font-size: 12px; border-radius: 6px; }

    .badge {
      display: inline-flex;
      align-items: center;
      gap: 5px;
      background: #1e3a8a;
      color: #bfdbfe;
      padding: 3px 10px;
      border-radius: 999px;
      font-size: 12px;
      font-weight: 600;
    }
    .badge.ok { background: rgba(16, 185, 129, 0.16); color: #6ee7b7; border: 1px solid rgba(16, 185, 129, 0.35); }
    .badge.err { background: rgba(239, 68, 68, 0.16); color: #fca5a5; border: 1px solid rgba(239, 68, 68, 0.35); }
    .badge.warn { background: rgba(245, 158, 11, 0.16); color: #fcd34d; border: 1px solid rgba(245, 158, 11, 0.35); }
    .badge.clickable { cursor: pointer; }
    .badge.clickable:hover { filter: brightness(1.2); }

    /* Recent searches strip */
    .history-strip {
      display: flex;
      gap: 8px;
      flex-wrap: wrap;
      align-items: center;
      margin-top: 10px;
    }
    .history-chip {
      display: inline-flex;
      align-items: center;
      gap: 6px;
      background: #0f172a;
      border: 1px solid var(--border);
      padding: 4px 10px;
      border-radius: 999px;
      font-size: 12px;
      color: #cbd5e1;
      cursor: pointer;
    }
    .history-chip:hover { border-color: var(--blue); color: #fff; }

    /* Tables */
    .table-wrap {
      overflow-x: auto;
      border-radius: 12px;
      border: 1px solid var(--border);
      background: var(--surface);
    }
    table { width: 100%; border-collapse: collapse; }
    th, td {
      padding: 11px 13px;
      text-align: left;
      border-bottom: 1px solid #202b47;
      font-size: 14px;
    }
    th {
      background: var(--surface-2);
      color: #cbd5e1;
      font-weight: 600;
      font-size: 12.5px;
      text-transform: uppercase;
      letter-spacing: 0.03em;
    }
    tr:last-child td { border-bottom: none; }
    tr:hover td { background: rgba(59, 130, 246, 0.06); }
    .link-btn { color: #60a5fa; text-decoration: none; font-weight: 600; }
    .link-btn:hover { text-decoration: underline; }
    .artist-link { color: #e2e8f0; cursor: pointer; border-bottom: 1px dashed #475569; }
    .artist-link:hover { color: #67e8f9; border-bottom-color: #67e8f9; }
    mark {
      background: rgba(250, 204, 21, 0.28);
      color: #fef08a;
      padding: 0 2px;
      border-radius: 3px;
    }

    details summary {
      cursor: pointer;
      font-weight: 600;
      color: #93c5fd;
      list-style: none;
      display: flex;
      align-items: center;
      justify-content: space-between;
    }
    details[open] summary { margin-bottom: 12px; }

    .meta-bar {
      display: flex;
      justify-content: space-between;
      align-items: center;
      flex-wrap: wrap;
      gap: 8px;
      margin: 10px 0;
      color: var(--muted);
      font-size: 13.5px;
    }

    /* Log console */
    .log-console {
      background: #070b14;
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 12px;
      height: 360px;
      overflow-y: auto;
      font-family: "SFMono-Regular", Menlo, Consolas, monospace;
      font-size: 12.5px;
      line-height: 1.55;
      margin-top: 12px;
    }
    .log-line { padding: 3px 4px; border-bottom: 1px solid #111827; word-break: break-word; }
    .log-time { color: #64748b; margin-right: 8px; }
    .log-lvl { font-weight: 700; padding: 1px 6px; border-radius: 4px; margin-right: 8px; font-size: 11px; }
    .lvl-DEBUG { background: #312e81; color: #c4b5fd; }
    .lvl-INFO { background: #064e3b; color: #6ee7b7; }
    .lvl-WARNING { background: #78350f; color: #fcd34d; }
    .lvl-ERROR { background: #7f1d1d; color: #fca5a5; }

    /* Toast notifications */
    #toastBox {
      position: fixed;
      right: 20px;
      bottom: 20px;
      z-index: 100;
      display: flex;
      flex-direction: column;
      gap: 8px;
    }
    .toast {
      background: #1e293b;
      color: #f8fafc;
      border: 1px solid #334155;
      border-left: 4px solid var(--blue);
      padding: 10px 14px;
      border-radius: 8px;
      font-size: 13px;
      box-shadow: 0 10px 25px rgba(0, 0, 0, 0.4);
      animation: fadeIn 0.2s ease;
    }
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
            <div class="brand-sub">FastAPI • MongoDB Sharding + Replica Set rs0 • Redis Cache • PostgreSQL 3NF ORM</div>
          </div>
        </div>
        <div class="row">
          <span id="topTotalBadge" class="badge">MongoDB: —</span>
          <button class="secondary sm" onclick="loadHealth(true)">Оновити статус БД</button>
        </div>
      </div>

      <div class="health-row">
        <div id="healthBadges" class="health-badges">
          <span class="badge">Перевірка сервісів...</span>
        </div>
      </div>
    </div>
  </header>

  <main class="container">
    <nav class="tabs">
      <button class="tab-btn active" onclick="switchTab('catalog', this)">Каталог і пошук</button>
      <button class="tab-btn" onclick="switchTab('generator', this)">Генератор і Live-графіки</button>
      <button class="tab-btn" onclick="switchTab('cluster', this)">MapReduce і Міграція</button>
      <button class="tab-btn" onclick="switchTab('logs', this)">Логи (LIVE SSE)</button>
    </nav>

    <!-- TAB 1: CATALOG & SEARCH -->
    <section id="tab-catalog" class="tab-pane active">
      <div class="kpi-grid">
        <div class="kpi-card" style="border-top: 3px solid var(--emerald);">
          <div class="kpi-label">Статус кешу Redis</div>
          <div style="margin-top: 6px;">
            <span id="cacheBadge" class="badge ok">Очікування...</span>
          </div>
          <div id="cacheKeyText" class="kpi-sub">Нормалізований ключ: —</div>
        </div>

        <div class="kpi-card" style="border-top: 3px solid var(--cyan);">
          <div class="kpi-label">Час відповіді (Latency)</div>
          <div id="cacheLatency" class="kpi-val">— мс</div>
          <div class="kpi-sub">Ціль SLA: &lt; 100 мс</div>
        </div>

        <div class="kpi-card" style="border-top: 3px solid var(--blue);">
          <div class="kpi-label">Статистика Redis</div>
          <div id="redisHitsVal" class="kpi-val">—</div>
          <div id="redisStatsText" class="kpi-sub">Ключів: — | Hits: — | Misses: —</div>
        </div>

        <div class="kpi-card" style="display: flex; flex-direction: column; justify-content: space-between;">
          <div class="kpi-label">Керування кешем</div>
          <div class="kpi-sub" style="margin: 6px 0;">TTL = 300 с • Автоінвалідація</div>
          <button class="secondary sm" onclick="clearRedisCache()">Очистити кеш Redis</button>
        </div>
      </div>

      <div class="panel">
        <h3>Пошук та фільтрація (комбінований + Fuzzy Search)</h3>
        <div class="row">
          <input id="qArtist" type="text" style="flex: 1; min-width: 180px;" placeholder="Виконавець (напр. Queen або Quenn)" onkeydown="onSearchEnter(event)" />
          <input id="qTitle" type="text" style="flex: 1; min-width: 180px;" placeholder="Назва треку (напр. Love або lovee)" onkeydown="onSearchEnter(event)" />
          <select id="qGenre" onchange="loadTracks()">
            <option value="">Усі жанри (за замовч. Rock)</option>
            <option value="Rock">Rock</option>
            <option value="Pop">Pop</option>
            <option value="Hip-Hop">Hip-Hop</option>
            <option value="Jazz-Hop">Jazz-Hop</option>
            <option value="Indie">Indie</option>
            <option value="Electronic">Electronic</option>
            <option value="Metal">Metal</option>
            <option value="R&amp;B">R&amp;B</option>
          </select>
          <button onclick="loadTracks()">Знайти</button>
          <button class="secondary" onclick="resetFilters()">Скинути</button>
        </div>

        <div id="recentSearches" class="history-strip">
          <span style="font-size: 12px; color: var(--muted);">Останні запити:</span>
        </div>
      </div>

      <div class="panel">
        <details>
          <summary>
            <span>+ Додати новий трек у БД (через повний ланцюжок UI → Controller → Service → MongoDB)</span>
            <span style="font-size: 12px; color: var(--muted);">Натисніть, щоб розгорнути</span>
          </summary>
          <div class="row">
            <input id="cTitle" type="text" placeholder="Назва треку" />
            <input id="cArtist" type="text" placeholder="Виконавець" />
            <input id="cAlbum" type="text" placeholder="Альбом" />
            <select id="cGenre">
              <option value="Rock">Rock</option>
              <option value="Pop">Pop</option>
              <option value="Hip-Hop">Hip-Hop</option>
              <option value="Jazz-Hop">Jazz-Hop</option>
              <option value="Indie">Indie</option>
              <option value="Electronic">Electronic</option>
              <option value="Metal">Metal</option>
              <option value="R&amp;B">R&amp;B</option>
            </select>
            <input id="cYear" type="number" value="2024" min="1900" max="2030" style="width: 90px;" />
            <input id="cDuration" type="number" value="215" min="10" max="3600" style="width: 95px;" />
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
            <tr>
              <th>Виконавець</th>
              <th>Назва треку</th>
              <th>Альбом</th>
              <th>Жанр</th>
              <th>Рік</th>
              <th>Тривалість</th>
              <th>Посилання</th>
            </tr>
          </thead>
          <tbody id="tracksBody"></tbody>
        </table>
      </div>
    </section>

    <!-- TAB 2: GENERATOR & LIVE CHARTS -->
    <section id="tab-generator" class="tab-pane">
      <div class="panel" style="border-color: rgba(6, 182, 212, 0.5);">
        <div style="display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 10px; margin-bottom: 12px;">
          <h3 style="margin: 0;">Генератор потоку даних (10 – 5 000 док/с)</h3>
          <span id="genStatusBadge" class="badge">Зупинено</span>
        </div>

        <div class="row" style="margin-bottom: 12px;">
          <label style="font-size: 13px; color: #cbd5e1;">Швидкість (док/с):</label>
          <input id="genRateSlider" type="range" min="10" max="5000" step="10" value="50"
                 style="flex: 1; min-width: 200px; max-width: 340px; padding: 0;"
                 oninput="syncGenRate(this.value)" onchange="applyGenRate()" />
          <input id="genRateInput" type="number" min="10" max="5000" step="10" value="50"
                 style="width: 95px;"
                 onchange="syncGenRate(this.value); applyGenRate();" />
          <button class="cyan" onclick="startGenerator()">Старт</button>
          <button class="secondary" onclick="stopGenerator()">Стоп</button>
          <button class="secondary" onclick="cleanupGenerator()">Очистити тестові</button>
        </div>

        <div class="row" style="gap: 6px;">
          <span style="font-size: 12px; color: var(--muted);">Швидкі пресети:</span>
          <button class="secondary sm" onclick="setPresetRate(50)">50 док/с</button>
          <button class="secondary sm" onclick="setPresetRate(500)">500 док/с</button>
          <button class="secondary sm" onclick="setPresetRate(1500)">1 500 док/с</button>
          <button class="secondary sm" onclick="setPresetRate(5000)">5 000 док/с</button>
        </div>
      </div>

      <div class="kpi-grid">
        <div class="kpi-card">
          <div class="kpi-label">Фактична швидкість</div>
          <div id="kpiGenActual" class="kpi-val" style="color: #67e8f9;">0 док/с</div>
          <div id="kpiGenTarget" class="kpi-sub">Ціль: 50 док/с</div>
        </div>
        <div class="kpi-card">
          <div class="kpi-label">Збережено за сесію</div>
          <div id="kpiGenSaved" class="kpi-val">0</div>
          <div id="kpiGenErrors" class="kpi-sub">Помилок: 0</div>
        </div>
        <div class="kpi-card">
          <div class="kpi-label">Усього в MongoDB</div>
          <div id="kpiGenTotalDb" class="kpi-val" style="color: #6ee7b7;">—</div>
          <div class="kpi-sub">Оновлюється щосекунди</div>
        </div>
      </div>

      <div class="charts-grid">
        <div class="panel">
          <h3>Live-графік запису генератора (док/с)</h3>
          <div class="chart-box">
            <canvas id="genChart"></canvas>
          </div>
        </div>
        <div class="panel">
          <h3>Live-графік затримки пошуку (Latency, мс)</h3>
          <div class="chart-box">
            <canvas id="latencyChart"></canvas>
          </div>
        </div>
      </div>
    </section>

    <!-- TAB 3: MAPREDUCE & MIGRATION -->
    <section id="tab-cluster" class="tab-pane">
      <div class="panel" style="border-color: rgba(59, 130, 246, 0.5);">
        <h3>MapReduce збір та агрегація даних із 3 шардів (Scatter-Gather)</h3>
        <p style="font-size: 13px; color: var(--muted); margin-top: 0;">
          Паралельний <strong>Map</strong> на <code>shard_0</code>, <code>shard_1</code>, <code>shard_2</code> &rarr; <strong>Reduce</strong> згортка за жанрами.
        </p>
        <div class="row">
          <input id="mrQuery" type="text" style="min-width: 240px;" placeholder="Ключове слово (напр. Love або порожньо)" />
          <input id="mrMinYear" type="number" value="1990" min="1900" max="2030" style="width: 95px;" />
          <input id="mrMaxYear" type="number" value="2024" min="1900" max="2030" style="width: 95px;" />
          <button onclick="runMapReduce()">Запустити MapReduce по шардах</button>
        </div>

        <div id="mrSummary" style="margin: 12px 0; font-size: 14px; color: #93c5fd;"></div>

        <div class="table-wrap" style="margin-bottom: 16px;">
          <table>
            <thead>
              <tr>
                <th>Жанр (Reduce Key)</th>
                <th>Знайдено треків (Sum)</th>
                <th>Середня тривалість</th>
                <th>Опитані шарди (Map Nodes)</th>
              </tr>
            </thead>
            <tbody id="mrGenreBody"></tbody>
          </table>
        </div>

        <h4 style="margin: 0 0 10px 0; color: #cbd5e1;">Зібрані приклади треків із різних шардів:</h4>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Джерело (Шард)</th>
                <th>Виконавець</th>
                <th>Назва треку</th>
                <th>Жанр</th>
                <th>Рік</th>
              </tr>
            </thead>
            <tbody id="mrSamplesBody"></tbody>
          </table>
        </div>
      </div>

      <div class="panel" style="border-color: rgba(168, 85, 247, 0.5);">
        <h3>Міграція даних на іншу БД або сервер</h3>
        <p style="font-size: 13px; color: var(--muted); margin-top: 0;">
          Перенесення з <code>MongoDB (track_cards)</code> у нормалізовану реляційну БД <code>PostgreSQL (3NF)</code> або на інший сервер <code>MongoDB</code>.
        </p>
        <div class="row">
          <select id="migMode">
            <option value="mongo_to_postgres">MongoDB (NoSQL) &rarr; PostgreSQL (SQL 3NF)</option>
            <option value="mongo_to_mongo">MongoDB &rarr; Інша БД / сервер MongoDB</option>
          </select>
          <input id="migTargetUri" type="text" style="flex: 1; min-width: 260px;" placeholder="URI цільової БД (порожньо = за замовчуванням)" />
          <input id="migLimit" type="number" value="10000" min="0" max="60000" style="width: 110px;" title="0 = усі записи" />
          <button class="purple" onclick="runMigration()">Запустити міграцію</button>
        </div>
        <div id="migResult" style="margin-top: 12px; font-size: 13.5px; color: #e9d5ff; white-space: pre-line;"></div>
      </div>
    </section>

    <!-- TAB 4: REAL-TIME LOGS (SSE) -->
    <section id="tab-logs" class="tab-pane">
      <div class="panel" style="border-color: rgba(245, 158, 11, 0.5);">
        <div style="display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 10px; margin-bottom: 12px;">
          <h3 style="margin: 0;">Сервісне вікно логів (Real-Time)</h3>
          <div>
            <span id="sseStatus" class="badge ok">LIVE (SSE)</span>
            <span id="logCountText" style="font-size: 12px; color: var(--muted); margin-left: 8px;"></span>
          </div>
        </div>

        <div class="row">
          <label style="font-size: 13px; color: #cbd5e1;">Рівень сервера:</label>
          <select id="serverLogLevel" onchange="changeServerLogLevel()">
            <option value="DEBUG">DEBUG (усі деталі)</option>
            <option value="INFO" selected>INFO (стандартний)</option>
            <option value="WARNING">WARNING (попередження + помилки)</option>
            <option value="ERROR">ERROR (тільки помилки)</option>
          </select>

          <input id="logSearchInput" type="text" style="flex: 1; min-width: 200px;" placeholder="Пошук по логах (напр. CACHE HIT)" oninput="loadLogs()" />
          <select id="logFilterLevel" onchange="loadLogs()">
            <option value="ALL">Фільтр: усі рівні</option>
            <option value="DEBUG">Тільки DEBUG</option>
            <option value="INFO">Тільки INFO</option>
            <option value="WARNING">Тільки WARNING</option>
            <option value="ERROR">Тільки ERROR</option>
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
    let genChart = null;
    let latencyChart = null;

    function showToast(msg, type = "info") {
      const box = document.getElementById("toastBox");
      const el = document.createElement("div");
      el.className = `toast ${type}`;
      el.textContent = msg;
      box.appendChild(el);
      setTimeout(() => el.remove(), 3200);
    }

    function switchTab(name, btn) {
      document.querySelectorAll(".tab-pane").forEach(p => p.classList.remove("active"));
      document.querySelectorAll(".tab-btn").forEach(b => b.classList.remove("active"));
      document.getElementById("tab-" + name).classList.add("active");
      if (btn) btn.classList.add("active");
      if (name === "generator") {
        if (genChart) genChart.resize();
        if (latencyChart) latencyChart.resize();
      }
    }

    function escapeHtml(str) {
      return String(str).replace(/[&<>"']/g, s => ({
        "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"
      }[s]));
    }

    function highlightText(text, query) {
      const safe = escapeHtml(text);
      const q = (query || "").trim();
      if (!q) return safe;
      const escapedQ = q.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
      try {
        return safe.replace(new RegExp(`(${escapedQ})`, "gi"), "<mark>$1</mark>");
      } catch (e) {
        return safe;
      }
    }

    function initCharts() {
      if (typeof Chart === "undefined") return;
      const commonGrid = { color: "rgba(148, 163, 184, 0.14)" };
      const commonTick = { color: "#94a3b8", font: { size: 11 } };

      genChart = new Chart(document.getElementById("genChart"), {
        type: "line",
        data: {
          labels: [],
          datasets: [
            {
              label: "Фактична (док/с)",
              data: [],
              borderColor: "#06b6d4",
              backgroundColor: "rgba(6, 182, 212, 0.18)",
              fill: true,
              tension: 0.3,
              pointRadius: 2
            },
            {
              label: "Цільова (док/с)",
              data: [],
              borderColor: "#94a3b8",
              borderDash: [5, 5],
              fill: false,
              tension: 0.1,
              pointRadius: 0
            }
          ]
        },
        options: {
          responsive: true,
          maintainAspectRatio: false,
          animation: false,
          plugins: { legend: { labels: { color: "#cbd5e1", font: { size: 11 } } } },
          scales: {
            x: { ticks: commonTick, grid: commonGrid },
            y: { beginAtZero: true, ticks: commonTick, grid: commonGrid }
          }
        }
      });

      latencyChart = new Chart(document.getElementById("latencyChart"), {
        type: "bar",
        data: {
          labels: [],
          datasets: [
            {
              label: "Затримка (мс): зелений = Redis HIT, помаранчевий = MongoDB",
              data: [],
              backgroundColor: [],
              borderRadius: 5
            }
          ]
        },
        options: {
          responsive: true,
          maintainAspectRatio: false,
          animation: false,
          plugins: { legend: { labels: { color: "#cbd5e1", font: { size: 11 } } } },
          scales: {
            x: { ticks: commonTick, grid: commonGrid },
            y: { beginAtZero: true, ticks: commonTick, grid: commonGrid }
          }
        }
      });
    }

    function pushGenPoint(actual, target) {
      if (!genChart) return;
      const t = new Date().toLocaleTimeString("uk-UA");
      genChart.data.labels.push(t);
      genChart.data.datasets[0].data.push(actual);
      genChart.data.datasets[1].data.push(target);
      if (genChart.data.labels.length > 25) {
        genChart.data.labels.shift();
        genChart.data.datasets[0].data.shift();
        genChart.data.datasets[1].data.shift();
      }
      genChart.update("none");
    }

    function pushLatencyPoint(label, ms, isHit) {
      if (!latencyChart) return;
      latencyChart.data.labels.push(label);
      latencyChart.data.datasets[0].data.push(ms);
      latencyChart.data.datasets[0].backgroundColor.push(isHit ? "#10b981" : "#f59e0b");
      if (latencyChart.data.labels.length > 14) {
        latencyChart.data.labels.shift();
        latencyChart.data.datasets[0].data.shift();
        latencyChart.data.datasets[0].backgroundColor.shift();
      }
      latencyChart.update("none");
    }

    function recordSearchHistory(artist, title, genre, count, isHit) {
      const label = [artist, title, genre].filter(Boolean).join(" • ") || "Rock (default)";
      const entry = { artist, title, genre, label, count, isHit };
      searchHistory.unshift(entry);
      if (searchHistory.length > 8) searchHistory.pop();

      const box = document.getElementById("recentSearches");
      box.innerHTML = `<span style="font-size: 12px; color: var(--muted);">Останні запити:</span>` +
        searchHistory.map((h, idx) => {
          const stClass = h.count > 0 ? "ok" : "warn";
          const stText = h.count > 0 ? `Знайдено: ${h.count}` : "Пусто";
          return `<span class="history-chip" onclick="replaySearch(${idx})">
            <span>${escapeHtml(h.label)}</span>
            <span class="badge ${stClass}" style="padding:1px 6px; font-size:11px;">${stText}</span>
          </span>`;
        }).join("");
    }

    function replaySearch(idx) {
      const h = searchHistory[idx];
      if (!h) return;
      document.getElementById("qArtist").value = h.artist || "";
      document.getElementById("qTitle").value = h.title || "";
      document.getElementById("qGenre").value = h.genre || "";
      loadTracks();
    }

    function filterByArtist(name) {
      document.getElementById("qArtist").value = name;
      document.getElementById("qTitle").value = "";
      loadTracks();
    }

    function filterByGenre(genre) {
      document.getElementById("qGenre").value = genre;
      loadTracks();
    }

    function onSearchEnter(e) {
      if (e.key === "Enter") loadTracks();
    }

    function syncGenRate(val) {
      document.getElementById("genRateSlider").value = val;
      document.getElementById("genRateInput").value = val;
    }

    function setPresetRate(val) {
      syncGenRate(val);
      applyGenRate();
    }

    function renderGenStats(s) {
      const badge = document.getElementById("genStatusBadge");
      badge.textContent = s.running ? `ПРАЦЮЄ (${s.actual_rate} док/с)` : "Зупинено";
      badge.className = s.running ? "badge ok" : "badge";

      document.getElementById("kpiGenActual").textContent = `${s.actual_rate} док/с`;
      document.getElementById("kpiGenTarget").textContent = `Ціль: ${s.target_rate} док/с`;
      document.getElementById("kpiGenSaved").textContent = s.total_saved.toLocaleString("uk-UA");
      document.getElementById("kpiGenErrors").textContent = `Помилок: ${s.errors}`;
      if (s.total_in_db >= 0) {
        const formatted = s.total_in_db.toLocaleString("uk-UA");
        document.getElementById("kpiGenTotalDb").textContent = formatted;
        document.getElementById("totalText").textContent = `Усього документів у MongoDB: ${formatted}`;
        document.getElementById("topTotalBadge").textContent = `MongoDB: ${formatted} треків`;
      }
      pushGenPoint(s.running ? s.actual_rate : 0, s.running ? s.target_rate : 0);
    }

    async function loadGeneratorStats() {
      try {
        const res = await fetch("/api/generator/stats");
        renderGenStats(await res.json());
      } catch (e) {}
    }

    async function startGenerator() {
      const rate = parseInt(document.getElementById("genRateInput").value || "50", 10);
      const res = await fetch("/api/generator/start", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ rate })
      });
      renderGenStats(await res.json());
      showToast(`Генератор запущено (${rate} док/с)`, "ok");
    }

    async function stopGenerator() {
      const res = await fetch("/api/generator/stop", { method: "POST" });
      renderGenStats(await res.json());
      loadHealth();
      showToast("Генератор зупинено");
    }

    async function applyGenRate() {
      const rate = parseInt(document.getElementById("genRateInput").value || "50", 10);
      const res = await fetch("/api/generator/rate", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ rate })
      });
      renderGenStats(await res.json());
    }

    async function cleanupGenerator() {
      const res = await fetch("/api/generator/cleanup", { method: "POST" });
      const data = await res.json();
      renderGenStats(data.stats);
      loadHealth();
      showToast(`Видалено синтетичних записів: ${data.deleted}`, "ok");
    }

    async function loadHealth(notify = false) {
      try {
        const res = await fetch("/api/health");
        const h = await res.json();
        const labels = {
          mongodb: "MongoDB",
          redis: "Redis",
          postgres: "PostgreSQL",
          replica_set: "Replica Set rs0"
        };
        const box = document.getElementById("healthBadges");
        box.innerHTML = Object.entries(labels).map(([k, title]) => {
          const item = h[k] || { ok: false, detail: "N/A" };
          const cls = item.ok ? "ok" : "err";
          return `<span class="badge ${cls}">${title}: ${escapeHtml(item.detail)}</span>`;
        }).join("");
        if (notify) showToast("Статус усіх баз даних оновлено", "ok");
      } catch (e) {}
    }

    async function loadTracks() {
      const artist = document.getElementById("qArtist").value;
      const title = document.getElementById("qTitle").value;
      const genre = document.getElementById("qGenre").value;
      const params = new URLSearchParams({ limit: "25" });
      if (artist) params.set("artist", artist);
      if (title) params.set("title", title);
      if (genre) params.set("genre", genre);

      document.getElementById("statusText").textContent = "Виконується запит...";
      const res = await fetch("/api/tracks?" + params.toString());
      if (!res.ok) {
        document.getElementById("statusText").textContent = `Помилка сервера (${res.status})`;
        showToast("Помилка виконання пошуку", "err");
        return;
      }
      const data = await res.json();
      const isHit = (data.cache_status || "").includes("HIT");

      const badge = document.getElementById("cacheBadge");
      badge.textContent = data.cache_status || "N/A";
      badge.className = isHit ? "badge ok" : "badge warn";
      document.getElementById("cacheLatency").textContent = `${data.latency_ms} мс`;
      document.getElementById("cacheLatency").style.color = data.latency_ms < 100 ? "#6ee7b7" : "#fcd34d";
      document.getElementById("cacheKeyText").textContent = `Ключ: ${data.cache_key}`;

      if (data.redis_stats && data.redis_stats.connected) {
        const hits = data.redis_stats.keyspace_hits || 0;
        const misses = data.redis_stats.keyspace_misses || 0;
        const ratio = hits + misses > 0 ? Math.round((hits / (hits + misses)) * 100) : 0;
        document.getElementById("redisHitsVal").textContent = `${ratio}% HIT`;
        document.getElementById("redisStatsText").textContent =
          `Ключів: ${data.redis_stats.cached_queries} | Hits: ${hits} | Misses: ${misses}`;
      } else {
        document.getElementById("redisHitsVal").textContent = "OFFLINE";
      }

      document.getElementById("statusText").textContent = `Режим: ${data.query_mode} | Показано: ${data.count}`;
      document.getElementById("totalText").textContent = `Усього документів у MongoDB: ${data.total_in_db.toLocaleString("uk-UA")}`;
      document.getElementById("topTotalBadge").textContent = `MongoDB: ${data.total_in_db.toLocaleString("uk-UA")} треків`;

      const shortLbl = ([artist, title, genre].filter(Boolean).join("/") || "Rock").slice(0, 14);
      pushLatencyPoint(shortLbl, data.latency_ms, isHit);
      recordSearchHistory(artist, title, genre, data.count, isHit);

      const tbody = document.getElementById("tracksBody");
      tbody.innerHTML = "";
      if (!data.items.length) {
        tbody.innerHTML = `<tr><td colspan="7" style="text-align:center; color: var(--muted); padding: 24px;">Записів не знайдено</td></tr>`;
        return;
      }

      for (const item of data.items) {
        const rawLink = (item.source_link || "").trim();
        let linkHtml = `<span style="color:#64748b;">—</span>`;
        if (rawLink) {
          const href = rawLink.startsWith("http")
            ? rawLink
            : `https://www.lyricsfreak.com${rawLink.startsWith("/") ? "" : "/"}${rawLink}`;
          linkHtml = `<a href="${escapeHtml(href)}" target="_blank" rel="noopener noreferrer" class="link-btn">Відкрити ↗</a>`;
        }

        const tr = document.createElement("tr");
        const safeArtistAttr = escapeHtml(item.artist_name).replace(/'/g, "\\'");
        const safeGenreAttr = escapeHtml(item.genre).replace(/'/g, "\\'");
        tr.innerHTML = `
          <td><span class="artist-link" onclick="filterByArtist('${safeArtistAttr}')">${highlightText(item.artist_name, artist)}</span></td>
          <td><strong>${highlightText(item.title, title)}</strong></td>
          <td style="color: #cbd5e1;">${escapeHtml(item.album_title)}</td>
          <td><span class="badge clickable" onclick="filterByGenre('${safeGenreAttr}')">${escapeHtml(item.genre)}</span></td>
          <td>${item.release_year}</td>
          <td>${item.duration_sec} с</td>
          <td>${linkHtml}</td>
        `;
        tbody.appendChild(tr);
      }
    }

    async function createTrack() {
      const title = document.getElementById("cTitle").value.trim();
      const artist_name = document.getElementById("cArtist").value.trim();
      const album_title = document.getElementById("cAlbum").value.trim();
      const genre = document.getElementById("cGenre").value;
      const release_year = parseInt(document.getElementById("cYear").value || "2024", 10);
      const duration_sec = parseInt(document.getElementById("cDuration").value || "210", 10);

      if (!title || !artist_name || !album_title) {
        showToast("Заповніть назву треку, виконавця та альбом", "err");
        return;
      }

      const res = await fetch("/api/tracks", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ title, artist_name, album_title, genre, release_year, duration_sec })
      });

      if (res.ok) {
        document.getElementById("cTitle").value = "";
        document.getElementById("cArtist").value = "";
        document.getElementById("cAlbum").value = "";
        document.getElementById("qArtist").value = artist_name;
        showToast(`Трек «${artist_name} — ${title}» збережено у MongoDB`, "ok");
        await loadTracks();
        await loadHealth();
      } else {
        showToast("Помилка при збереженні запису", "err");
      }
    }

    async function clearRedisCache() {
      const res = await fetch("/api/cache/clear", { method: "POST" });
      const data = await res.json();
      showToast(`Кеш Redis очищено (видалено ключів: ${data.deleted_keys})`, "ok");
      await loadTracks();
    }

    function resetFilters() {
      document.getElementById("qArtist").value = "";
      document.getElementById("qTitle").value = "";
      document.getElementById("qGenre").value = "";
      loadTracks();
    }

    async function runMapReduce() {
      const q = document.getElementById("mrQuery").value;
      const minYear = document.getElementById("mrMinYear").value || "1975";
      const maxYear = document.getElementById("mrMaxYear").value || "2024";
      const params = new URLSearchParams({ q, min_year: minYear, max_year: maxYear });

      document.getElementById("mrSummary").textContent = "Виконується Map на 3 шардах та Reduce...";
      const res = await fetch("/api/mapreduce?" + params.toString());
      const data = await res.json();

      const perShardText = data.shard_breakdown
        .map(s => `${s.shard}: ${s.matched_docs}`)
        .join(" | ");
      document.getElementById("mrSummary").textContent =
        `Запит: "${data.query}" (${data.year_range}) | Усього зібрано: ${data.total_matched} треків (${perShardText})`;

      const genreBody = document.getElementById("mrGenreBody");
      genreBody.innerHTML = "";
      for (const row of data.reduced_by_genre) {
        const tr = document.createElement("tr");
        tr.innerHTML = `
          <td><span class="badge">${escapeHtml(row.genre)}</span></td>
          <td><strong>${row.total_tracks}</strong></td>
          <td>${row.avg_duration_sec} с</td>
          <td>${escapeHtml(row.shards.join(", "))}</td>
        `;
        genreBody.appendChild(tr);
      }

      const samplesBody = document.getElementById("mrSamplesBody");
      samplesBody.innerHTML = "";
      for (const item of data.sample_tracks) {
        const tr = document.createElement("tr");
        tr.innerHTML = `
          <td><span class="badge">${escapeHtml(item.shard)}</span></td>
          <td>${escapeHtml(item.artist_name)}</td>
          <td><strong>${escapeHtml(item.title)}</strong></td>
          <td>${escapeHtml(item.genre)}</td>
          <td>${item.release_year}</td>
        `;
        samplesBody.appendChild(tr);
      }
    }

    async function runMigration() {
      const mode = document.getElementById("migMode").value;
      const target_uri = document.getElementById("migTargetUri").value;
      const limit = parseInt(document.getElementById("migLimit").value || "10000", 10);

      document.getElementById("migResult").textContent = "Виконується міграція та перевірка цілісності записів...";
      const res = await fetch("/api/migrate", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ mode, target_uri, limit })
      });
      const data = await res.json();
      if (!res.ok) {
        document.getElementById("migResult").textContent = "Помилка: " + (data.detail || "невідома помилка");
        showToast("Помилка міграції", "err");
        return;
      }
      let extra = "";
      if (data.migrated_artists !== undefined) {
        extra = `\nРозкладено по таблицях: artists=${data.migrated_artists}, albums=${data.migrated_albums}, tracks=${data.migrated_records}`;
      }
      document.getElementById("migResult").textContent =
        `Статус: ${data.status} | Режим: ${data.mode}\n` +
        `Джерело: ${data.source}\n` +
        `Призначення: ${data.target}\n` +
        `Перенесено та підтверджено записів: ${data.verified_target_records} за ${data.elapsed_sec} с` + extra;
      loadHealth();
      showToast(`Міграція завершена (${data.verified_target_records} зап.)`, "ok");
    }

    function renderLogLine(entry) {
      const div = document.createElement("div");
      div.className = "log-line";
      div.innerHTML =
        `<span class="log-time">[${escapeHtml(entry.timestamp)}]</span>` +
        `<span class="log-lvl lvl-${escapeHtml(entry.level)}">${escapeHtml(entry.level)}</span>` +
        `<span>${escapeHtml(entry.message)}</span>`;
      return div;
    }

    function matchesCurrentLogFilter(entry) {
      const q = document.getElementById("logSearchInput").value.trim().toLowerCase();
      const lvl = document.getElementById("logFilterLevel").value;
      if (lvl !== "ALL" && entry.level !== lvl) return false;
      if (q) {
        const hay = `${entry.timestamp} ${entry.level} ${entry.logger} ${entry.message}`.toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    }

    async function loadLogs() {
      const q = document.getElementById("logSearchInput").value;
      const level = document.getElementById("logFilterLevel").value;
      const params = new URLSearchParams({ q, level, limit: "200" });

      const res = await fetch("/api/logs?" + params.toString());
      const data = await res.json();

      document.getElementById("serverLogLevel").value = data.active_level;
      document.getElementById("logCountText").textContent = `Показано записів: ${data.count}`;

      const box = document.getElementById("logConsole");
      box.innerHTML = "";
      for (const entry of data.items) {
        box.appendChild(renderLogLine(entry));
      }
      box.scrollTop = box.scrollHeight;
    }

    async function changeServerLogLevel() {
      const level = document.getElementById("serverLogLevel").value;
      await fetch("/api/logs/level", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ level })
      });
      showToast(`Рівень логування сервера: ${level}`);
    }

    async function sendTestLogs() {
      await fetch("/api/logs/test", { method: "POST" });
    }

    async function clearLogs() {
      await fetch("/api/logs/clear", { method: "POST" });
      await loadLogs();
      showToast("Буфер логів очищено");
    }

    function connectLogStream() {
      const es = new EventSource("/api/logs/stream");
      const badge = document.getElementById("sseStatus");

      es.onopen = () => {
        badge.textContent = "LIVE (SSE)";
        badge.className = "badge ok";
      };
      es.onerror = () => {
        badge.textContent = "Перепідключення...";
        badge.className = "badge warn";
      };
      es.onmessage = (event) => {
        const entry = JSON.parse(event.data);
        if (!matchesCurrentLogFilter(entry)) return;
        const box = document.getElementById("logConsole");
        box.appendChild(renderLogLine(entry));
        box.scrollTop = box.scrollHeight;
      };
    }

    initCharts();
    loadGeneratorStats();
    setInterval(loadGeneratorStats, 1000);
    loadHealth();
    setInterval(loadHealth, 5000);
    loadLogs();
    connectLogStream();
    loadTracks();
    runMapReduce();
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