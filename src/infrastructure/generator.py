import random
import threading
import time
from typing import Dict, Optional
from uuid import uuid4


GENRES = ["Rock", "Pop", "Hip-Hop", "Jazz-Hop", "Indie", "Electronic", "Metal", "R&B"]
ARTISTS = [
    "Queen", "ABBA", "Adele", "Coldplay", "Radiohead", "Daft Punk",
    "Metallica", "Arctic Monkeys", "Pink Floyd", "The Beatles",
    "Imagine Dragons", "Muse", "Linkin Park", "Nirvana", "Depeche Mode",
]
ADJECTIVES = ["Electric", "Midnight", "Golden", "Silent", "Neon", "Velvet", "Cosmic", "Broken", "Wild", "Lost"]
NOUNS = ["Echo", "Horizon", "Symphony", "Pulse", "Dream", "Shadow", "Rhythm", "Sky", "Memory", "Light"]


class SyntheticTrackGenerator:
    """
    Фоновий генератор потоку треків (10–5 000 док/с) із підтримкою Backpressure
    та записом через ResilientShardedWritePipeline.
    """

    def __init__(self, collection, write_pipeline=None, logger=None):
        self.collection = collection
        self.write_pipeline = write_pipeline
        self.logger = logger

        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

        self.running = False
        self.target_rate = 50
        self.effective_rate = 50
        self.actual_rate = 0
        self.backpressure_factor = 1.0
        self.total_generated = 0
        self.total_saved = 0
        self.dropped_backpressure = 0
        self.errors = 0

    @staticmethod
    def _make_doc() -> Dict:
        artist = random.choice(ARTISTS)
        title = f"{random.choice(ADJECTIVES)} {random.choice(NOUNS)} #{random.randint(100, 9999)}"
        return {
            "_id": str(uuid4()),
            "title": title,
            "duration_sec": random.randint(120, 360),
            "source_link": "",
            "synthetic": True,
            "artist": {
                "id": str(uuid4()),
                "name": artist,
                "genre": random.choice(GENRES),
            },
            "album": {
                "id": str(uuid4()),
                "title": f"{artist} — Live Sessions",
                "release_year": random.randint(1975, 2024),
            },
        }

    def start(self, rate: int = 50) -> Dict:
        with self._lock:
            self.target_rate = max(10, min(5000, int(rate)))
            if self.running:
                return self.get_stats()
            self.running = True
            self._stop_event.clear()
            self._thread = threading.Thread(target=self._run_loop, daemon=True)
            self._thread.start()
        if self.logger:
            self.logger.info(f"Генератор запущено (цільова швидкість: {self.target_rate} док/с)")
        return self.get_stats()

    def stop(self) -> Dict:
        with self._lock:
            self.running = False
            self._stop_event.set()
            t = self._thread
        if t and t.is_alive():
            t.join(timeout=2.0)
        with self._lock:
            self.actual_rate = 0
        if self.logger:
            self.logger.info("Генератор зупинено")
        return self.get_stats()

    def set_rate(self, rate: int) -> Dict:
        with self._lock:
            self.target_rate = max(10, min(5000, int(rate)))
        if self.logger:
            self.logger.info(f"Цільову швидкість генератора змінено на {self.target_rate} док/с")
        return self.get_stats()

    def cleanup_synthetic(self) -> int:
        deleted = 0
        try:
            res = self.collection.delete_many({"synthetic": True})
            deleted += res.deleted_count
        except Exception:
            pass
        if self.write_pipeline:
            for col in self.write_pipeline.sharded_repo.shards:
                try:
                    res = col.delete_many({"synthetic": True})
                    deleted += res.deleted_count
                except Exception:
                    pass
        with self._lock:
            self.total_generated = 0
            self.total_saved = 0
            self.dropped_backpressure = 0
            self.errors = 0
        if self.logger:
            self.logger.warning(f"Очищено синтетичні записи генератора: {deleted} док.")
        return deleted

    def _run_loop(self) -> None:
        tick = 0.2  # 5 циклів на секунду
        while not self._stop_event.is_set():
            t0 = time.perf_counter()

            # 1. Зчитуємо сигнал Backpressure від черг шардів
            bp = self.write_pipeline.get_backpressure_factor() if self.write_pipeline else 1.0
            with self._lock:
                self.backpressure_factor = bp
                eff_rate = int(self.target_rate * bp)
                self.effective_rate = eff_rate

            if eff_rate <= 0:
                # Черги переповнені (>=95%) — генератор призупиняється (Backpressure PAUSE)
                with self._lock:
                    self.actual_rate = 0
                self._stop_event.wait(tick)
                continue

            batch_count = max(1, int(eff_rate * tick))
            docs = [self._make_doc() for _ in range(batch_count)]

            saved_now = 0
            dropped_now = 0
            if self.write_pipeline:
                for doc in docs:
                    if self.write_pipeline.enqueue(doc):
                        saved_now += 1
                    else:
                        dropped_now += 1
            else:
                try:
                    self.collection.insert_many(docs, ordered=False)
                    saved_now = len(docs)
                except Exception:
                    with self._lock:
                        self.errors += 1

            elapsed = max(0.001, time.perf_counter() - t0)
            sleep_time = max(0.0, tick - elapsed)
            if sleep_time > 0:
                self._stop_event.wait(sleep_time)

            total_tick = max(0.001, time.perf_counter() - t0)
            with self._lock:
                self.total_generated += len(docs)
                self.total_saved += saved_now
                self.dropped_backpressure += dropped_now
                self.actual_rate = int(saved_now / total_tick)

    def get_stats(self) -> Dict:
        try:
            total_in_db = self.collection.count_documents({})
        except Exception:
            total_in_db = -1

        with self._lock:
            return {
                "running": self.running,
                "target_rate": self.target_rate,
                "effective_rate": self.effective_rate,
                "actual_rate": self.actual_rate,
                "backpressure_factor": self.backpressure_factor,
                "total_generated": self.total_generated,
                "total_saved": self.total_saved,
                "dropped_backpressure": self.dropped_backpressure,
                "errors": self.errors,
                "total_in_db": total_in_db,
            }