import random
import threading
import time
from typing import Dict, Optional
from uuid import uuid4

SAMPLE_ARTISTS = [
    "Queen", "ABBA", "Adele", "Pink Floyd", "Coldplay",
    "Nirvana", "Imagine Dragons", "The Beatles", "Linkin Park", "Radiohead",
]
SAMPLE_GENRES = ["Rock", "Pop", "Hip-Hop", "Jazz-Hop", "Indie", "Electronic", "Metal", "R&B"]
SAMPLE_WORDS = [
    "Love", "Night", "Dream", "Fire", "Sky", "Echo", "Star", "Heart",
    "Shadow", "Light", "Rhythm", "Soul", "Storm", "Ocean", "Horizon",
]


class SyntheticTrackGenerator:
    """
    Фоновий генератор потоку треків із динамічним керуванням швидкістю (10–5000 док/с).
    """

    def __init__(self, collection, logger=None):
        self.collection = collection
        self.logger = logger
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

        self.running = False
        self.target_rate = 50
        self.actual_rate = 0.0
        self.total_generated = 0
        self.total_saved = 0
        self.errors = 0

    def _make_doc(self) -> Dict:
        artist = random.choice(SAMPLE_ARTISTS)
        w1, w2 = random.sample(SAMPLE_WORDS, 2)
        return {
            "_id": str(uuid4()),
            "title": f"{w1} {w2} #{random.randint(100, 9999)}",
            "duration_sec": random.randint(120, 360),
            "source_link": f"/synthetic/{artist.lower().replace(' ', '-')}-{w1.lower()}.html",
            "artist": {
                "id": str(uuid4()),
                "name": artist,
                "genre": random.choice(SAMPLE_GENRES),
            },
            "album": {
                "id": str(uuid4()),
                "title": f"{artist} - Live Stream",
                "release_year": random.randint(1975, 2026),
            },
            "synthetic": True,
        }

    def start(self, rate: Optional[int] = None) -> Dict:
        with self._lock:
            if rate is not None:
                self.target_rate = max(10, min(5000, int(rate)))
            if self.running:
                return self.get_stats()
            self._stop_event.clear()
            self.running = True
            self._thread = threading.Thread(target=self._run_loop, daemon=True)
            self._thread.start()

        if self.logger:
            self.logger.info(
                f"Генератор даних запущено (цільова швидкість: {self.target_rate} док/с)"
            )
        return self.get_stats()

    def stop(self) -> Dict:
        with self._lock:
            self._stop_event.set()
            self.running = False
            self.actual_rate = 0.0
        if self.logger:
            self.logger.warning(
                f"Генератор даних зупинено (усього збережено за сесію: {self.total_saved})"
            )
        return self.get_stats()

    def set_rate(self, rate: int) -> Dict:
        clamped = max(10, min(5000, int(rate)))
        with self._lock:
            self.target_rate = clamped
        if self.logger:
            self.logger.info(f"Швидкість генератора змінено на {clamped} док/с")
        return self.get_stats()

    def cleanup_synthetic(self) -> int:
        res = self.collection.delete_many({"synthetic": True})
        deleted = res.deleted_count
        with self._lock:
            self.total_generated = 0
            self.total_saved = 0
            self.errors = 0
        if self.logger:
            self.logger.warning(f"Видалено синтетичних записів генератора: {deleted}")
        return deleted

    def _run_loop(self) -> None:
        tick = 0.2
        while not self._stop_event.is_set():
            t0 = time.perf_counter()
            with self._lock:
                rate = self.target_rate

            batch_size = max(1, int(round(rate * tick)))
            docs = [self._make_doc() for _ in range(batch_size)]

            try:
                self.collection.insert_many(docs, ordered=False)
                dt = max(time.perf_counter() - t0, 1e-4)
                with self._lock:
                    self.total_generated += batch_size
                    self.total_saved += batch_size
                    self.actual_rate = round(batch_size / max(dt, tick), 1)
            except Exception as exc:
                with self._lock:
                    self.errors += 1
                if self.logger:
                    self.logger.error(f"Помилка запису пакета генератора: {exc}")

            elapsed = time.perf_counter() - t0
            sleep_time = tick - elapsed
            if sleep_time > 0:
                self._stop_event.wait(sleep_time)

        with self._lock:
            self.running = False
            self.actual_rate = 0.0

    def get_stats(self) -> Dict:
        try:
            total_in_db = self.collection.count_documents({})
        except Exception:
            total_in_db = -1

        with self._lock:
            return {
                "running": self.running,
                "target_rate": self.target_rate,
                "actual_rate": self.actual_rate,
                "total_generated": self.total_generated,
                "total_saved": self.total_saved,
                "errors": self.errors,
                "total_in_db": total_in_db,
            }