from typing import List, Optional
from uuid import UUID, uuid4

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
import uvicorn

from src.application.handlers import TrackMetadataService
from src.domain.models import TrackMetadataDTO
from src.infrastructure.repositories import TrackMetadataRepository

app = FastAPI(title="Music Catalog UI — MongoDB Flow")

# Ініціалізуємо ланцюжок: Репозиторій -> Сервіс -> Контролер
metadata_repo = TrackMetadataRepository()
metadata_service = TrackMetadataService(metadata_repo=metadata_repo)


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
        if artist and artist.strip():
            dtos = self.service.search_by_artist(artist.strip(), limit=limit)
            mode = f"пошук за виконавцем: '{artist.strip()}'"
        elif title and title.strip():
            dtos = self.service.search_by_title(title.strip(), limit=limit)
            mode = f"пошук за назвою: '{title.strip()}'"
        elif genre and genre.strip():
            dtos = self.service.filter_by_genre_and_year(genre.strip(), 1900, 2030, limit=limit)
            mode = f"фільтр за жанром: '{genre.strip()}'"
        else:
            dtos = self.service.filter_by_genre_and_year("Rock", 1975, 2024, limit=limit)
            mode = "за замовчуванням (жанр Rock, перші 20 записів)"

        return {
            "total_in_db": self.service.get_total_count(),
            "query_mode": mode,
            "count": len(dtos),
            "items": [self._dto_to_response(d) for d in dtos],
        }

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
        return self._dto_to_response(saved_dto)


track_controller = TrackController(service=metadata_service)


@app.get("/api/tracks", response_model=dict)
def api_get_tracks(
    artist: Optional[str] = Query(default=None),
    title: Optional[str] = Query(default=None),
    genre: Optional[str] = Query(default=None),
    limit: int = Query(default=20, ge=1, le=100),
):
    return track_controller.search_tracks(artist=artist, title=title, genre=genre, limit=limit)


@app.post("/api/tracks", response_model=TrackResponseItem, status_code=201)
def api_create_track(payload: CreateTrackRequest):
    return track_controller.create_track(payload)


HTML_PAGE = """
<!DOCTYPE html>
<html lang="uk">
<head>
  <meta charset="UTF-8" />
  <title>Music Catalog — MongoDB UI</title>
  <style>
    body { font-family: Arial, sans-serif; background: #14161f; color: #f1f5f9; margin: 0; padding: 24px; }
    .container { max-width: 980px; margin: 0 auto; }
    h1 { margin-top: 0; color: #93c5fd; }
    .flow { background: #1e2230; padding: 12px 16px; border-radius: 8px; margin-bottom: 20px; font-size: 14px; color: #cbd5e1; border-left: 4px solid #60a5fa; }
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
  </style>
</head>
<body>
  <div class="container">
    <h1>Music Catalog — Перегляд та пошук треків (MongoDB)</h1>
    <div class="flow">
      <strong>Повний флоу:</strong> UI (Браузер) &rarr; <code>TrackController</code> &rarr; <code>TrackMetadataService</code> &rarr; <code>TrackMetadataRepository</code> &rarr; <code>MongoDB (track_cards)</code> &rarr; назад на UI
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

      document.getElementById("statusText").textContent = "Виконується запит до БД...";
      const res = await fetch("/api/tracks?" + params.toString());
      const data = await res.json();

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

    loadTracks();
  </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
def index():
    return HTML_PAGE


if __name__ == "__main__":
    uvicorn.run("ui_app:app", host="127.0.0.1", port=8000, reload=False)