from collections import deque
import json
import os
import random
import threading
import time
from typing import Callable, Dict, List, Optional


class CircuitBreaker:
    """Класичний Circuit Breaker: CLOSED -> OPEN -> HALF-OPEN -> CLOSED."""

    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF-OPEN"

    def __init__(self, name: str, failure_threshold: int = 3, recovery_timeout: float = 8.0):
        self.name = name
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.state = self.CLOSED
        self.failure_count = 0
        self.last_failure_time = 0.0
        self._lock = threading.Lock()

    def allow_request(self) -> bool:
        with self._lock:
            if self.state == self.CLOSED:
                return True
            if self.state == self.OPEN:
                if (time.monotonic() - self.last_failure_time) >= self.recovery_timeout:
                    self.state = self.HALF_OPEN
                    return True
                return False
            # HALF_OPEN: пропускаємо пробний запит
            return True

    def record_success(self) -> None:
        with self._lock:
            self.failure_count = 0
            self.state = self.CLOSED

    def record_failure(self) -> None:
        with self._lock:
            self.failure_count += 1
            self.last_failure_time = time.monotonic()
            if self.failure_count >= self.failure_threshold or self.state == self.HALF_OPEN:
                self.state = self.OPEN

    def get_status(self) -> Dict:
        with self._lock:
            return {
                "name": self.name,
                "state": self.state,
                "failures": self.failure_count,
            }


def retry_with_backoff(
    fn: Callable,
    max_attempts: int = 3,
    base_delay: float = 0.05,
    max_delay: float = 0.5,
):
    """Retry з Exponential Backoff + Full Jitter (захист від Thundering Herd)."""
    last_exc = None
    for attempt in range(max_attempts):
        try:
            return fn()
        except Exception as exc:
            last_exc = exc
            if attempt < max_attempts - 1:
                exp_delay = min(max_delay, base_delay * (2 ** attempt))
                jitter = random.uniform(0, exp_delay)
                time.sleep(jitter)
    raise last_exc


class ResilientShardedWritePipeline:
    """
    Пер-шардові буферні черги + Circuit Breaker + Backpressure + дії при переповненні.
    """

    def __init__(self, sharded_repo, max_queue_size: int = 5000, logger=None):
        self.sharded_repo = sharded_repo
        self.num_shards = sharded_repo.num_shards
        self.max_queue_size = max_queue_size
        self.logger = logger

        self._locks = [threading.Lock() for _ in range(self.num_shards)]
        self.queues: List[deque] = [deque() for _ in range(self.num_shards)]
        self.breakers = [
            CircuitBreaker(name=f"shard_{i}", failure_threshold=2, recovery_timeout=6.0)
            for i in range(self.num_shards)
        ]

        self.written_counts = [0] * self.num_shards
        self.overflow_alerts = [False] * self.num_shards
        self.dropped_counts = [0] * self.num_shards
        self.dumped_counts = [0] * self.num_shards
        self.redistributed_counts = [0] * self.num_shards
        self.last_write_ms = [0.0] * self.num_shards

        self._stop_event = threading.Event()
        self._workers: List[threading.Thread] = []
        for idx in range(self.num_shards):
            t = threading.Thread(target=self._worker_loop, args=(idx,), daemon=True)
            t.start()
            self._workers.append(t)

    def enqueue(self, doc: Dict) -> bool:
        """Кладе документ у чергу відповідної шарди. Повертає False при переповненні."""
        artist = doc.get("artist", {})
        shard_idx = self.sharded_repo.get_shard_index(artist.get("id"), artist.get("name", ""))
        with self._locks[shard_idx]:
            if len(self.queues[shard_idx]) >= self.max_queue_size:
                self.overflow_alerts[shard_idx] = True
                return False
            self.queues[shard_idx].append(doc)
            if len(self.queues[shard_idx]) >= int(self.max_queue_size * 0.95):
                self.overflow_alerts[shard_idx] = True
            return True

    def get_backpressure_factor(self) -> float:
        """
        Сигнал Backpressure для генератора (від 0.0 до 1.0):
        - < 50% заповнення черг -> 1.0 (повна швидкість)
        - 50–75% -> 0.5 (сповільнити вдвічі)
        - 75–95% -> 0.2 (жорстке гальмування)
        - >= 95% -> 0.0 (пауза генерації до розвантаження)
        """
        max_fill = 0.0
        for i in range(self.num_shards):
            with self._locks[i]:
                fill = len(self.queues[i]) / max(1, self.max_queue_size)
                if fill > max_fill:
                    max_fill = fill

        if max_fill >= 0.95:
            return 0.0
        if max_fill >= 0.75:
            return 0.2
        if max_fill >= 0.50:
            return 0.5
        return 1.0

    def _worker_loop(self, shard_idx: int) -> None:
        breaker = self.breakers[shard_idx]
        col = self.sharded_repo.shards[shard_idx]

        while not self._stop_event.is_set():
            batch = []
            with self._locks[shard_idx]:
                while self.queues[shard_idx] and len(batch) < 200:
                    batch.append(self.queues[shard_idx].popleft())

            if not batch:
                self._stop_event.wait(0.1)
                continue

            if not breaker.allow_request():
                # Шарда в стані OPEN — повертаємо пакет у голову черги й чекаємо
                with self._locks[shard_idx]:
                    for d in reversed(batch):
                        self.queues[shard_idx].appendleft(d)
                self._stop_event.wait(0.5)
                continue

            t0 = time.perf_counter()
            try:
                retry_with_backoff(
                    lambda: col.insert_many(batch, ordered=False),
                    max_attempts=2,
                    base_delay=0.03,
                )
                dt_ms = round((time.perf_counter() - t0) * 1000, 2)
                breaker.record_success()
                with self._locks[shard_idx]:
                    self.written_counts[shard_idx] += len(batch)
                    self.last_write_ms[shard_idx] = dt_ms
                    if len(self.queues[shard_idx]) < int(self.max_queue_size * 0.8):
                        self.overflow_alerts[shard_idx] = False
            except Exception as exc:
                breaker.record_failure()
                with self._locks[shard_idx]:
                    for d in reversed(batch):
                        self.queues[shard_idx].appendleft(d)
                if self.logger:
                    self.logger.error(
                        f"[CircuitBreaker {breaker.state}] Помилка запису в shard_{shard_idx} "
                        f"(у черзі: {len(self.queues[shard_idx])}): {exc}"
                    )
                self._stop_event.wait(0.5)

    # --- ДІЇ АДМІНІСТРАТОРА ПРИ ПЕРЕПОВНЕННІ ЧЕРГИ ---

    def admin_clear_queue(self, shard_idx: int) -> int:
        with self._locks[shard_idx]:
            cnt = len(self.queues[shard_idx])
            self.queues[shard_idx].clear()
            self.dropped_counts[shard_idx] += cnt
            self.overflow_alerts[shard_idx] = False
        if self.logger:
            self.logger.warning(f"Адмін очистив чергу shard_{shard_idx} (видалено {cnt} док.)")
        return cnt

    def admin_dump_queue_to_disk(self, shard_idx: int) -> Dict:
        os.makedirs("logs", exist_ok=True)
        path = f"logs/overflow_shard_{shard_idx}_{int(time.time())}.json"
        with self._locks[shard_idx]:
            docs = list(self.queues[shard_idx])
            self.queues[shard_idx].clear()
            self.dumped_counts[shard_idx] += len(docs)
            self.overflow_alerts[shard_idx] = False
        with open(path, "w", encoding="utf-8") as f:
            json.dump(docs, f, ensure_ascii=False, indent=2)
        if self.logger:
            self.logger.warning(
                f"Адмін вивантажив чергу shard_{shard_idx} на диск ({len(docs)} док. -> {path})"
            )
        return {"file": path, "count": len(docs)}

    def admin_redistribute_queue(self, shard_idx: int) -> Dict:
        live_targets = [
            i for i in range(self.num_shards)
            if i != shard_idx and self.breakers[i].state != CircuitBreaker.OPEN
        ]
        if not live_targets:
            return {"redistributed": 0, "targets": [], "error": "Немає живих шард"}

        with self._locks[shard_idx]:
            docs = list(self.queues[shard_idx])
            self.queues[shard_idx].clear()
            self.redistributed_counts[shard_idx] += len(docs)
            self.overflow_alerts[shard_idx] = False

        for n, doc in enumerate(docs):
            target = live_targets[n % len(live_targets)]
            with self._locks[target]:
                self.queues[target].append(doc)

        if self.logger:
            self.logger.warning(
                f"Адмін перерозподілив {len(docs)} док. із shard_{shard_idx} на живі шарди {live_targets}"
            )
        return {"redistributed": len(docs), "targets": [f"shard_{i}" for i in live_targets]}

    def get_metrics(self) -> Dict:
        shards_info = []
        any_overflow = False
        for i in range(self.num_shards):
            with self._locks[i]:
                q_len = len(self.queues[i])
                overflow = self.overflow_alerts[i]
                written = self.written_counts[i]
                last_ms = self.last_write_ms[i]
            if overflow:
                any_overflow = True
            try:
                db_count = self.sharded_repo.shards[i].count_documents({})
                online = True
            except Exception:
                db_count = -1
                online = False

            shards_info.append(
                {
                    "shard": f"shard_{i}",
                    "shard_idx": i,
                    "online": online,
                    "db_count": db_count,
                    "queue_size": q_len,
                    "queue_max": self.max_queue_size,
                    "fill_pct": round((q_len / max(1, self.max_queue_size)) * 100, 1),
                    "written_session": written,
                    "last_write_ms": last_ms,
                    "circuit_breaker": self.breakers[i].get_status(),
                    "overflow_alert": overflow,
                }
            )
        return {
            "backpressure_factor": self.get_backpressure_factor(),
            "any_overflow": any_overflow,
            "shards": shards_info,
        }

    def graceful_shutdown(self) -> None:
        """Graceful Shutdown: зупиняє воркери та скидає незаписані дані на диск."""
        if self.logger:
            self.logger.warning("Graceful Shutdown: завершення воркерів черг шардів...")
        self._stop_event.set()
        for t in self._workers:
            t.join(timeout=2.0)
        for i in range(self.num_shards):
            if len(self.queues[i]) > 0:
                self.admin_dump_queue_to_disk(i)