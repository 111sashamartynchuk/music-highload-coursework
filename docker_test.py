import psycopg2
import time
import logging
import os

# Створюємо папку для логів всередині контейнера
os.makedirs("logs", exist_ok=True)

# Налаштовуємо логування (пишемо і в консоль, і у файл)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler("logs/app.log"),
        logging.StreamHandler()
    ]
)

def test_db_connection():
    logging.info("Очікування запуску PostgreSQL (5 секунд)...")
    time.sleep(5)  # Даємо базі час на ініціалізацію

    try:
        # Підключаємось до БД через змінні оточення Docker
        conn = psycopg2.connect(
            host=os.getenv("DB_HOST", "db"),
            database=os.getenv("DB_NAME", "music_db"),
            user=os.getenv("DB_USER", "postgres"),
            password=os.getenv("DB_PASSWORD", "postgres")
        )
        cur = conn.cursor()
        logging.info("Успішне підключення до бази даних PostgreSQL!")

        # 1. Створюємо таблицю
        cur.execute("""
            CREATE TABLE IF NOT EXISTS test_tracks (
                id SERIAL PRIMARY KEY,
                title VARCHAR(100),
                artist VARCHAR(100)
            )
        """)
        conn.commit()
        logging.info("Таблицю 'test_tracks' створено (або вона вже існує).")

        # 2. Зберігаємо дані (Запит до БД)
        cur.execute("INSERT INTO test_tracks (title, artist) VALUES (%s, %s)", ("Bohemian Rhapsody", "Queen"))
        conn.commit()
        logging.info("Запис 'Bohemian Rhapsody - Queen' успішно збережено в БД.")

        # 3. Читаємо дані (Запит до БД)
        cur.execute("SELECT * FROM test_tracks;")
        rows = cur.fetchall()
        logging.info(f"Прочитано дані з БД: {rows}")

        cur.close()
        conn.close()
        logging.info("Роботу з БД успішно завершено.")

    except Exception as e:
        logging.error(f"Помилка при роботі з БД: {e}")

if __name__ == "__main__":
    test_db_connection()