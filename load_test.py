from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import statistics
import time
import urllib.parse
import urllib.request

BASE_URL = "http://127.0.0.1:8000"


def send_get(path: str) -> tuple[bool, float]:
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(f"{BASE_URL}{path}", timeout=5) as resp:
            resp.read()
            ok = resp.status == 200
    except Exception:
        ok = False
    return ok, (time.perf_counter() - t0) * 1000.0


def run_stage(name: str, urls: list[str], total_requests: int, concurrency: int) -> dict:
    latencies = []
    ok_count = 0
    t_start = time.perf_counter()

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        futures = [
            pool.submit(send_get, urls[i % len(urls)])
            for i in range(total_requests)
        ]
        for fut in as_completed(futures):
            ok, ms = fut.result()
            if ok:
                ok_count += 1
            latencies.append(ms)

    elapsed = time.perf_counter() - t_start
    rps = total_requests / max(elapsed, 1e-4)
    latencies.sort()
    p50 = statistics.median(latencies)
    p95 = latencies[int(0.95 * len(latencies)) - 1]
    p99 = latencies[int(0.99 * len(latencies)) - 1]
    avg = statistics.mean(latencies)

    result = {
        "stage": name,
        "requests": total_requests,
        "concurrency": concurrency,
        "ok": ok_count,
        "errors": total_requests - ok_count,
        "elapsed_sec": round(elapsed, 2),
        "rps": round(rps, 1),
        "avg_ms": round(avg, 2),
        "p50_ms": round(p50, 2),
        "p95_ms": round(p95, 2),
        "p99_ms": round(p99, 2),
    }
    status = "PASS (<100 мс)" if p95 < 100 else "WARN (>=100 мс)"
    print(
        f"{name:<32} | RPS: {result['rps']:>6.1f} | "
        f"Avg: {result['avg_ms']:>6.2f} мс | p95: {result['p95_ms']:>6.2f} мс | "
        f"OK: {ok_count}/{total_requests} | {status}"
    )
    return result


def main():
    print("=== НАВАНТАЖУВАЛЬНЕ ТЕСТУВАННЯ MUSIC CATALOG (10+ RPS) ===")

    cached_urls = [
        "/api/tracks?artist=Queen&title=Love&limit=25",
        "/api/tracks?title=Lucky+One&limit=25",
        "/api/tracks?genre=Rock&limit=25",
        "/api/tracks?artist=ABBA&limit=25",
    ]
    for u in cached_urls:
        send_get(u)

    uncached_urls = [
        f"/api/tracks?title={urllib.parse.quote(w)}&limit=25"
        for w in [
            "night", "heart", "dream", "fire", "rain", "star", "world", "time",
            "baby", "home", "life", "light", "moon", "sun", "blue", "wind",
            "road", "eyes", "hand", "song", "dance", "soul", "gold", "cold",
            "wild", "free", "dark", "sweet", "broken", "forever",
        ]
    ]

    results = [
        run_stage("1. Redis HIT (concurrency=4)", cached_urls, total_requests=100, concurrency=4),
        run_stage("2. Redis HIT (concurrency=10)", cached_urls, total_requests=250, concurrency=10),
        run_stage("3. Redis HIT (concurrency=20)", cached_urls, total_requests=500, concurrency=20),
        run_stage("4. MongoDB Read (concurrency=5)", uncached_urls, total_requests=30, concurrency=5),
    ]

    with open("load_test_results.json", "w", encoding="utf-8") as f:
        json.dump(results, f, ensure_ascii=False, indent=2)
    print("\nРезультати збережено у load_test_results.json")


if __name__ == "__main__":
    main()