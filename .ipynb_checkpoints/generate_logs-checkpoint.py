"""
generate_logs.py
────────────────
Generates realistic NASA-style HTTP access logs for the pipeline demo.
Produces ~50,000 log lines covering 90 days of traffic, including
intentional bad-actor IPs with bursts of 404/500 errors.
"""

import random
import gzip
import os
from datetime import datetime, timedelta

# ── Constants ────────────────────────────────────────────────────────────────

METHODS   = ["GET", "POST", "PUT", "DELETE", "HEAD"]
ENDPOINTS = [
    "/index.html", "/login", "/api/users", "/api/orders",
    "/static/app.js", "/static/style.css", "/health",
    "/api/products", "/api/search", "/admin/dashboard",
    "/api/v2/metrics", "/robots.txt", "/favicon.ico",
    "/api/auth/token", "/api/auth/refresh",
]
HTTP_VERSIONS = ["HTTP/1.0", "HTTP/1.1", "HTTP/2.0"]

# Normal traffic distribution
NORMAL_STATUS_WEIGHTS = [200, 200, 200, 301, 304, 400, 404, 500]
NORMAL_STATUSES       = [200,  201,  204,  301,  304,  400,  404,  500]

# Bad-actor IPs that hammer 404/500s (simulate DDoS / scanners)
BAD_ACTOR_IPS = [
    "45.33.32.156",
    "198.20.69.74",
    "66.240.236.119",
    "89.248.167.131",
    "185.220.101.45",
]
BAD_ACTOR_STATUS_WEIGHTS = [5, 5, 0, 0, 0, 10, 60, 20]

# Pool of legitimate IPs
LEGIT_IPS = [f"192.168.{random.randint(0,255)}.{random.randint(1,254)}"
             for _ in range(300)]
LEGIT_IPS += [f"10.0.{random.randint(0,9)}.{random.randint(1,254)}"
              for _ in range(100)]

USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15",
    "curl/7.68.0",
    "python-requests/2.28.0",
    "Googlebot/2.1 (+http://www.google.com/bot.html)",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36",
    "Go-http-client/1.1",
    "Apache-HttpClient/4.5.13",
]

START_DATE = datetime(2024, 1, 1)
END_DATE   = datetime(2024, 3, 31)
TOTAL_LOGS = 50_000
OUTPUT_PATH = "data/access_logs.log.gz"


# ── Helpers ──────────────────────────────────────────────────────────────────

def random_timestamp(start: datetime, end: datetime) -> str:
    delta   = end - start
    seconds = int(delta.total_seconds())
    t       = start + timedelta(seconds=random.randint(0, seconds))
    return t.strftime("%d/%b/%Y:%H:%M:%S +0000")


def make_log_line(ip: str, is_bad_actor: bool = False) -> str:
    ts      = random_timestamp(START_DATE, END_DATE)
    method  = random.choices(METHODS, weights=[60, 20, 8, 5, 7])[0]
    ep      = random.choice(ENDPOINTS)
    ver     = random.choices(HTTP_VERSIONS, weights=[5, 70, 25])[0]
    weights = BAD_ACTOR_STATUS_WEIGHTS if is_bad_actor else NORMAL_STATUS_WEIGHTS
    status  = random.choices(NORMAL_STATUSES, weights=weights)[0]
    size    = random.randint(0, 512_000) if status not in (301, 304) else 0
    ua      = random.choice(USER_AGENTS)
    ref     = random.choice(["-", "https://example.com", "https://google.com"])

    # Combined Log Format (Apache / Nginx / ELB compatible)
    return (
        f'{ip} - - [{ts}] "{method} {ep} {ver}" '
        f'{status} {size} "{ref}" "{ua}"'
    )


# ── Main ─────────────────────────────────────────────────────────────────────

def generate(n: int = TOTAL_LOGS, path: str = OUTPUT_PATH) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)

    bad_actor_count = int(n * 0.08)   # 8 % of traffic from bad actors
    normal_count    = n - bad_actor_count

    print(f"[generate_logs] Writing {n:,} log lines → {path}")

    with gzip.open(path, "wt", encoding="utf-8") as fh:
        # Normal traffic
        for _ in range(normal_count):
            ip  = random.choice(LEGIT_IPS)
            fh.write(make_log_line(ip) + "\n")

        # Bad-actor traffic (concentrated bursts)
        for _ in range(bad_actor_count):
            ip = random.choice(BAD_ACTOR_IPS)
            fh.write(make_log_line(ip, is_bad_actor=True) + "\n")

    size_mb = os.path.getsize(path) / 1_048_576
    print(f"[generate_logs] Done — {size_mb:.1f} MB compressed")


if __name__ == "__main__":
    generate()
