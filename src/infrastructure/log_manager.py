import asyncio
from collections import deque
from datetime import datetime
import logging
import os
import threading
from typing import Dict, List, Tuple


VALID_LEVELS = {
    "DEBUG": logging.DEBUG,
    "INFO": logging.INFO,
    "WARNING": logging.WARNING,
    "ERROR": logging.ERROR,
}


class RealtimeLogManager(logging.Handler):
    """
    Кастомний обробник логів:
    - зберігає історію в кільцевому буфері (для пошуку);
    - керує активним рівнем логування (DEBUG / INFO / WARNING / ERROR);
    - транслює нові записи підписникам SSE у реальному часі (потокобезпечно).
    """

    def __init__(self, max_records: int = 1000):
        super().__init__()
        self._lock = threading.Lock()
        self._records: deque = deque(maxlen=max_records)
        self._subscribers: List[Tuple[asyncio.AbstractEventLoop, asyncio.Queue]] = []
        self._counter = 0

    def emit(self, record: logging.LogRecord) -> None:
        try:
            msg = record.getMessage()
            with self._lock:
                self._counter += 1
                entry = {
                    "id": self._counter,
                    "timestamp": datetime.fromtimestamp(record.created).strftime("%H:%M:%S.%f")[:-3],
                    "level": record.levelname,
                    "logger": record.name,
                    "message": msg,
                }
                self._records.append(entry)
                subscribers_snapshot = list(self._subscribers)

            # Потокобезпечно відправляємо запис у всі активні SSE-потоки
            for loop, queue in subscribers_snapshot:
                if not loop.is_closed():
                    loop.call_soon_threadsafe(self._safe_put, queue, entry)
        except Exception:
            self.handleError(record)

    @staticmethod
    def _safe_put(queue: asyncio.Queue, entry: Dict) -> None:
        try:
            if queue.full():
                queue.get_nowait()
            queue.put_nowait(entry)
        except Exception:
            pass

    def subscribe(self) -> Tuple[asyncio.AbstractEventLoop, asyncio.Queue]:
        loop = asyncio.get_running_loop()
        queue: asyncio.Queue = asyncio.Queue(maxsize=200)
        with self._lock:
            self._subscribers.append((loop, queue))
        return loop, queue

    def unsubscribe(self, sub: Tuple[asyncio.AbstractEventLoop, asyncio.Queue]) -> None:
        with self._lock:
            if sub in self._subscribers:
                self._subscribers.remove(sub)

    def search(self, query: str = "", level: str = "ALL", limit: int = 200) -> List[Dict]:
        q = query.strip().lower()
        lvl = level.strip().upper()

        with self._lock:
            items = list(self._records)

        result = []
        for item in items:
            if lvl and lvl != "ALL" and item["level"] != lvl:
                continue
            if q:
                haystack = f"{item['timestamp']} {item['level']} {item['logger']} {item['message']}".lower()
                if q not in haystack:
                    continue
            result.append(item)

        return result[-limit:]

    def clear(self) -> None:
        with self._lock:
            self._records.clear()

    def set_app_level(self, level_name: str) -> str:
        lvl_key = level_name.strip().upper()
        if lvl_key not in VALID_LEVELS:
            raise ValueError(f"Непідтримуваний рівень логування: {level_name}")
        numeric_level = VALID_LEVELS[lvl_key]
        app_logger.setLevel(numeric_level)
        self.setLevel(numeric_level)
        return lvl_key

    def get_app_level(self) -> str:
        return logging.getLevelName(app_logger.level)


def _setup_logger() -> Tuple[logging.Logger, RealtimeLogManager]:
    logger = logging.getLogger("music_catalog")
    logger.setLevel(logging.INFO)
    logger.propagate = False

    manager = RealtimeLogManager(max_records=1000)
    manager.setLevel(logging.INFO)
    logger.addHandler(manager)

    # Дублювання в консоль
    console_handler = logging.StreamHandler()
    console_handler.setFormatter(
        logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    )
    logger.addHandler(console_handler)

    # Дублювання у файл logs/app.log
    os.makedirs("logs", exist_ok=True)
    file_handler = logging.FileHandler("logs/app.log", encoding="utf-8")
    file_handler.setFormatter(
        logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    )
    logger.addHandler(file_handler)

    return logger, manager


app_logger, log_manager = _setup_logger()