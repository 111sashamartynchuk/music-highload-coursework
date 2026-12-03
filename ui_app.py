import asyncio
import json
import time
from typing import Optional
from uuid import UUID, uuid4

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse, StreamingResponse
from pydantic import BaseModel
import uvicorn

from migrate_db import DatabaseMigrator
from src.application.handlers import TrackMetadataService
from src.domain.models import TrackMetadataDTO
from src.infrastructure.cache import RedisSearchCache
from src.infrastructure.log_manager import app_logger, log_manager
from src.infrastructure.repositories import (
    ShardedTrackMetadataRepository,
    TrackMetadataRepository,
)

app = FastAPI(title="Music Catalog UI — MongoDB Flow")

# Ініціалізуємо ланцюжок: Репозиторій -> Сервіс -> Контролер
metadata_repo = TrackMetadataRepository()
metadata_service = TrackMetadataService(metadata_repo=metadata_repo)
sharded_repo = ShardedTrackMetadataRepository(num_shards=3)

search_cache = RedisSearchCache(ttl_seconds=300)
db_migrator = DatabaseMigrator()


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

        if artist and artist.strip():
            dtos = self.service.search_by_artist(artist.strip(), limit=limit)
            mode = f"пошук за виконавцем: '{artist.strip()}'"
        elif title and title.strip():
            dtos = self.service.search_by_title(title.strip(), limit=limit)
            mode = f"пошук за назвою: '{title.strip()}'"
        elif genre and genre.strip():
            dtos = self.service.filter_by_genre_and_year(
                genre.strip(), 1900, 2030, limit=limit
            )
            mode = f"фільтр за жанром: '{genre.strip()}'"
        else:
            dtos = self.service.filter_by_genre_and_year(
                "Rock", 1975, 2024, limit=limit
            )
            mode = "за замовчуванням (жанр Rock, перші 25 записів)"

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
    app_logger.info(
        f"Запуск міграції: mode={payload.mode}, limit={payload.limit}"
    )
    try:
        if payload.mode == "mongo_to_mongo":
            uri = payload.target_uri.strip() or "mongodb://localhost:27017/"
            result = db_migrator.migrate_mongo_to_mongo(
                target_mongo_uri=uri,
                target_db=payload.target_db.strip() or "music_catalog_migrated",
                limit=lim,
            )
        else:
            dsn = payload.target_uri.strip() or None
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


HTML_PAGE = """
<!DOCTYPE html>
<html lang="uk">
<head>
  <meta charset="UTF-8" />
  <title>Music Catalog — MongoDB + Redis + Sharded MapReduce + Migration + Logs</title>
  <style>
    body { font-family: Arial, sans-serif; background: #14161f; color: #f1f5f9; margin: 0; padding: 24px; }
    .container { max-width: 980px; margin: 0 auto; }
    h1 { margin-top: 0; color: #93c5fd; }
    .flow { background: #1e2230; padding: 12px 16px; border-radius: 8px; margin-bottom: 18px; font-size: 14px; color: #cbd5e1; border-left: 4px solid #60a5fa; }
    .panel { background: #1e2230; padding: 16px; border-radius: 10px; margin-bottom: 18px; }
    .row { display: flex; gap: 10px; flex-wrap: wrap; }
    input, select, button { padding: 9px 12px; border-radius: 6px; border: 1px solid #334155; font-size: 14px; }
    input, select { background: #0f172a; color: #f8fafc; }
    button { background: #2563eb; color: #fff; border: none; cursor: pointer; font-weight: 600; }
    button:hover { background: #1d4ed8; }
    button.secondary { background: #334155; }
    button.secondary:hover { background: #475569; }
    .meta-bar { display: flex; justify-content: space-between; margin-bottom: 12px; color: #94a3b8; font-size: 14px; }
    table { width: 100%; border-collapse: collapse; background: #1e2230; border-radius: 10px; overflow: hidden; }
    th, td { padding: 10px 12px; text-align: left; border-bottom: 1px solid #2d3548; font-size: 14px; }
    th { background: #262d40; color: #e2e8f0; }
    tr:hover { background: #23293b; }
    .badge { background: #1e3a8a; color: #bfdbfe; padding: 2px 8px; border-radius: 999px; font-size: 12px; }
    .log-console {
      background: #0b0f19;
      border: 1px solid #334155;
      border-radius: 8px;
      padding: 12px;
      height: 260px;
      overflow-y: auto;
      font-family: "SFMono-Regular", Menlo, Consolas, monospace;
      font-size: 12.5px;
      line-height: 1.5;
      margin-top: 12px;
    }
    .log-line { padding: 2px 4px; border-bottom: 1px solid #151c2c; word-break: break-word; }
    .log-time { color: #64748b; margin-right: 8px; }
    .log-lvl { font-weight: 700; padding: 1px 6px; border-radius: 4px; margin-right: 8px; font-size: 11px; }
    .lvl-DEBUG { background: #312e81; color: #c4b5fd; }
    .lvl-INFO { background: #064e3b; color: #6ee7b7; }
    .lvl-WARNING { background: #78350f; color: #fcd34d; }
    .lvl-ERROR { background: #7f1d1d; color: #fca5a5; }
  </style>
</head>
<body>
  <div class="container">
    <h1>Music Catalog — Перегляд та пошук треків (MongoDB + Redis)</h1>
    <div class="flow">
      <strong>Повний флоу:</strong> UI (Браузер) &rarr; <code>TrackController</code> &rarr; <code>TrackMetadataService</code> &rarr; <strong><code>Redis Cache</code> (HIT)</strong> або <code>TrackMetadataRepository &rarr; MongoDB (track_cards)</code> &rarr; назад на UI
    </div>

    <div class="panel" style="border: 1px solid #10b981; display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 10px;">
      <div>
        <strong>Шар кешування Redis:</strong>
        <span id="cacheBadge" class="badge" style="background: #065f46; color: #a7f3d0;">Очікування...</span>
        <span id="cacheLatency" style="margin-left: 8px; color: #34d399; font-weight: bold;"></span>
        <div id="cacheKeyText" style="font-size: 12px; color: #94a3b8; margin-top: 4px;"></div>
      </div>
      <div style="text-align: right;">
        <div id="redisStatsText" style="font-size: 13px; color: #cbd5e1; margin-bottom: 6px;"></div>
        <button class="secondary" onclick="clearRedisCache()">Очистити кеш Redis</button>
      </div>
    </div>

    <div class="panel">
      <h3>Пошук та фільтрація записів із БД</h3>
      <div class="row">
        <input id="qArtist" type="text" placeholder="Виконавець (напр. Queen)" />
        <input id="qTitle" type="text" placeholder="Назва треку (напр. Love)" />
        <select id="qGenre">
          <option value="">Усі жанри (за замовчуванням Rock)</option>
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
    </div>

    <div class="panel">
      <h3>Додати новий трек у БД (через повний ланцюжок)</h3>
      <div class="row">
        <input id="cTitle" type="text" placeholder="Назва треку" required />
        <input id="cArtist" type="text" placeholder="Виконавець" required />
        <input id="cAlbum" type="text" placeholder="Альбом" required />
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
    </div>

    <div class="meta-bar">
      <span id="statusText">Завантаження...</span>
      <span id="totalText"></span>
    </div>

    <table>
      <thead>
        <tr>
          <th>Виконавець</th>
          <th>Назва треку</th>
          <th>Альбом</th>
          <th>Жанр</th>
          <th>Рік</th>
          <th>Тривалість</th>
        </tr>
      </thead>
      <tbody id="tracksBody"></tbody>
    </table>

    <div class="panel" style="margin-top: 24px; border: 1px solid #3b82f6;">
      <h3>MapReduce збір та агрегація даних із 3 шардів (Scatter-Gather)</h3>
      <p style="font-size: 13px; color: #94a3b8; margin-top: 0;">
        Паралельний <strong>Map</strong> на <code>shard_0</code>, <code>shard_1</code>, <code>shard_2</code> &rarr; <strong>Reduce</strong> згортка за жанрами та об'єднання знайдених треків.
      </p>
      <div class="row">
        <input id="mrQuery" type="text" placeholder="Ключове слово (напр. Love або порожньо)" />
        <input id="mrMinYear" type="number" value="1990" min="1900" max="2030" style="width: 95px;" />
        <input id="mrMaxYear" type="number" value="2024" min="1900" max="2030" style="width: 95px;" />
        <button onclick="runMapReduce()">Запустити MapReduce по шардах</button>
      </div>

      <div id="mrSummary" style="margin-top: 12px; font-size: 14px; color: #93c5fd;"></div>

      <table style="margin-top: 12px;">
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

      <h4 style="margin-bottom: 8px; color: #cbd5e1;">Зібрані приклади треків із різних шардів:</h4>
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

    <div class="panel" style="margin-top: 24px; border: 1px solid #a855f7;">
      <h3>Міграція даних на іншу БД або сервер</h3>
      <p style="font-size: 13px; color: #94a3b8; margin-top: 0;">
        Перенесення даних із <code>MongoDB (track_cards)</code> у нормалізовану реляційну БД <code>PostgreSQL (artists, albums, tracks)</code> або на інший сервер/БД <code>MongoDB</code>.
      </p>
      <div class="row">
        <select id="migMode">
          <option value="mongo_to_postgres">MongoDB (NoSQL) &rarr; PostgreSQL (SQL 3NF)</option>
          <option value="mongo_to_mongo">MongoDB &rarr; Інша БД / сервер MongoDB</option>
        </select>
        <input id="migTargetUri" type="text" style="min-width: 310px;" placeholder="URI цільової БД (порожньо = за замовчуванням)" />
        <input id="migLimit" type="number" value="10000" min="0" max="60000" style="width: 110px;" title="0 = усі 57 650 записів" />
        <button onclick="runMigration()" style="background: #7e22ce;">Запустити міграцію</button>
      </div>
      <div id="migResult" style="margin-top: 12px; font-size: 13px; color: #e9d5ff; white-space: pre-line;"></div>
    </div>

    <div class="panel" style="margin-top: 24px; border: 1px solid #f59e0b;">
      <div style="display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 10px;">
        <h3 style="margin: 0;">Сервісне вікно логів (Real-Time)</h3>
        <div>
          <span id="sseStatus" class="badge" style="background: #065f46; color: #a7f3d0;">LIVE (SSE)</span>
          <span id="logCountText" style="font-size: 12px; color: #94a3b8; margin-left: 8px;"></span>
        </div>
      </div>

      <div class="row" style="margin-top: 12px; align-items: center;">
        <label style="font-size: 13px; color: #cbd5e1;">Рівень сервера:</label>
        <select id="serverLogLevel" onchange="changeServerLogLevel()">
          <option value="DEBUG">DEBUG (усі деталі)</option>
          <option value="INFO" selected>INFO (стандартний)</option>
          <option value="WARNING">WARNING (попередження + помилки)</option>
          <option value="ERROR">ERROR (тільки помилки)</option>
        </select>

        <input id="logSearchInput" type="text" style="min-width: 220px;" placeholder="Пошук по логах (напр. CACHE HIT)" oninput="loadLogs()" />
        <select id="logFilterLevel" onchange="loadLogs()">
          <option value="ALL">Фільтр: усі рівні</option>
          <option value="DEBUG">Тільки DEBUG</option>
          <option value="INFO">Тільки INFO</option>
          <option value="WARNING">Тільки WARNING</option>
          <option value="ERROR">Тільки ERROR</option>
        </select>

        <button onclick="sendTestLogs()" style="background: #d97706;">Тест (D/I/W/E)</button>
        <button class="secondary" onclick="clearLogs()">Очистити</button>
      </div>

      <div id="logConsole" class="log-console"></div>
    </div>
  </div>

  <script>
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
      const data = await res.json();

      const badge = document.getElementById("cacheBadge");
      badge.textContent = data.cache_status || "N/A";
      badge.style.background = (data.cache_status || "").includes("HIT") ? "#065f46" : "#92400e";
      badge.style.color = (data.cache_status || "").includes("HIT") ? "#a7f3d0" : "#fde68a";
      document.getElementById("cacheLatency").textContent = `Час відповіді: ${data.latency_ms} мс`;
      document.getElementById("cacheKeyText").textContent = `Нормалізований ключ кешу: ${data.cache_key}`;
      if (data.redis_stats && data.redis_stats.connected) {
        document.getElementById("redisStatsText").textContent =
          `Ключів у кеші: ${data.redis_stats.cached_queries} | Hits: ${data.redis_stats.keyspace_hits} | Misses: ${data.redis_stats.keyspace_misses}`;
      }

      document.getElementById("statusText").textContent = `Режим: ${data.query_mode} | Показано: ${data.count}`;
      document.getElementById("totalText").textContent = `Усього документів у MongoDB: ${data.total_in_db}`;

      const tbody = document.getElementById("tracksBody");
      tbody.innerHTML = "";
      if (!data.items.length) {
        tbody.innerHTML = `<tr><td colspan="6">Записів не знайдено</td></tr>`;
        return;
      }
      for (const item of data.items) {
        const tr = document.createElement("tr");
        tr.innerHTML = `
          <td>${escapeHtml(item.artist_name)}</td>
          <td><strong>${escapeHtml(item.title)}</strong></td>
          <td>${escapeHtml(item.album_title)}</td>
          <td><span class="badge">${escapeHtml(item.genre)}</span></td>
          <td>${item.release_year}</td>
          <td>${item.duration_sec} с</td>
        `;
        tbody.appendChild(tr);
      }
    }

    async function createTrack() {
      const title = document.getElementById("cTitle").value;
      const artist_name = document.getElementById("cArtist").value;
      const album_title = document.getElementById("cAlbum").value;
      const genre = document.getElementById("cGenre").value;
      const release_year = parseInt(document.getElementById("cYear").value || "2024", 10);
      const duration_sec = parseInt(document.getElementById("cDuration").value || "210", 10);

      if (!title || !artist_name || !album_title) {
        alert("Заповніть назву треку, виконавця та альбом.");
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
        await loadTracks();
      } else {
        alert("Помилка при збереженні запису");
      }
    }

    async function clearRedisCache() {
      await fetch("/api/cache/clear", { method: "POST" });
      await loadTracks();
    }

    function resetFilters() {
      document.getElementById("qArtist").value = "";
      document.getElementById("qTitle").value = "";
      document.getElementById("qGenre").value = "";
      loadTracks();
    }

    function escapeHtml(str) {
      return String(str).replace(/[&<>"']/g, s => ({
        "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"
      }[s]));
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
    }

    async function sendTestLogs() {
      await fetch("/api/logs/test", { method: "POST" });
    }

    async function clearLogs() {
      await fetch("/api/logs/clear", { method: "POST" });
      await loadLogs();
    }

    function connectLogStream() {
      const es = new EventSource("/api/logs/stream");
      const badge = document.getElementById("sseStatus");

      es.onopen = () => {
        badge.textContent = "LIVE (SSE)";
        badge.style.background = "#065f46";
        badge.style.color = "#a7f3d0";
      };
      es.onerror = () => {
        badge.textContent = "Перепідключення...";
        badge.style.background = "#92400e";
        badge.style.color = "#fde68a";
      };
      es.onmessage = (event) => {
        const entry = JSON.parse(event.data);
        if (!matchesCurrentLogFilter(entry)) return;
        const box = document.getElementById("logConsole");
        box.appendChild(renderLogLine(entry));
        box.scrollTop = box.scrollHeight;
      };
    }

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
    uvicorn.run("ui_app:app", host="127.0.0.1", port=8000, reload=False)