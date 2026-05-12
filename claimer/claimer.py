"""
High-Performance Async Username Claimer / Sniper
================================================
USE RESPONSIBLY: Only use on platforms where you have explicit authorisation,
or on your own infrastructure. Automated account actions may violate platform ToS.

Architecture:
  - asyncio event-loop + aiohttp for fully non-blocking I/O
  - TCPConnector with keepalive to eliminate per-request TCP handshake overhead
  - Worker semaphore pool to bound concurrency
  - Immediate PATCH/POST claim on first 200 availability hit
  - Exponential backoff with jitter on HTTP 429
  - Rotating User-Agent pool to reduce fingerprinting surface
"""

import asyncio
import logging
import random
import time
from dataclasses import dataclass, field
from typing import Optional

import aiohttp
import yaml

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s.%(msecs)03d [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("claimer")

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

@dataclass
class Config:
    # API endpoints – override in config.yaml
    check_url: str = "https://api.example.com/users/{username}"
    claim_url: str = "https://api.example.com/account/username"
    claim_method: str = "PATCH"          # PATCH | POST | PUT
    claim_body_template: dict = field(default_factory=lambda: {"username": "{username}"})

    # Auth
    bearer_token: str = "YOUR_BEARER_TOKEN_HERE"

    # Concurrency
    max_workers: int = 10                 # parallel username slots
    check_interval: float = 0.05         # seconds between polls per worker (50 ms)

    # Backoff
    rate_limit_base: float = 1.0         # base wait on 429 (seconds)
    rate_limit_max: float = 60.0         # ceiling for backoff
    rate_limit_retries: int = 8

    # Connection pool (keepalive is the key latency lever)
    connector_limit: int = 100
    keepalive_timeout: int = 30          # seconds TCP connection stays open
    connect_timeout: float = 2.0
    read_timeout: float = 3.0

    # Misc
    usernames_file: str = "usernames.txt"


def load_config(path: str = "config.yaml") -> Config:
    try:
        with open(path) as f:
            data = yaml.safe_load(f) or {}
        return Config(**{k: v for k, v in data.items() if hasattr(Config, k)})
    except FileNotFoundError:
        log.warning("config.yaml not found – using defaults")
        return Config()


# ---------------------------------------------------------------------------
# Rotating User-Agent pool
# ---------------------------------------------------------------------------

USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_4_1) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4.1 Safari/605.1.15",
    "Mozilla/5.0 (X11; Linux x86_64; rv:125.0) Gecko/20100101 Firefox/125.0",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:124.0) Gecko/20100101 Firefox/124.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_4_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4.1 Mobile/15E148 Safari/604.1",
]


def realistic_headers(token: str) -> dict:
    """Return a convincing browser-like header set with a rotated UA."""
    return {
        "User-Agent": random.choice(USER_AGENTS),
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-US,en;q=0.9",
        "Accept-Encoding": "gzip, deflate, br",
        "Authorization": f"Bearer {token}",
        "Connection": "keep-alive",
        "Cache-Control": "no-cache",
        "DNT": "1",
    }


# ---------------------------------------------------------------------------
# Core worker
# ---------------------------------------------------------------------------

@dataclass
class ClaimResult:
    username: str
    claimed: bool
    latency_ms: float
    attempts: int
    error: Optional[str] = None


async def _exponential_backoff(attempt: int, base: float, ceiling: float) -> None:
    """Wait 2^attempt * base seconds, capped at ceiling, plus ±10 % jitter."""
    wait = min(base * (2 ** attempt), ceiling)
    wait *= random.uniform(0.9, 1.1)
    log.debug("Rate-limited – backing off %.2f s (attempt %d)", wait, attempt)
    await asyncio.sleep(wait)


async def check_and_claim(
    session: aiohttp.ClientSession,
    username: str,
    cfg: Config,
    sem: asyncio.Semaphore,
) -> ClaimResult:
    """
    Poll the check endpoint until the username is available, then fire the
    claim request as fast as possible (within the same keepalive connection).
    """
    check_url = cfg.check_url.format(username=username)
    attempts = 0
    rl_count = 0

    async with sem:
        while True:
            attempts += 1
            headers = realistic_headers(cfg.bearer_token)

            # ── Availability check ──────────────────────────────────────────
            try:
                t0 = time.perf_counter()
                async with session.get(check_url, headers=headers) as resp:
                    check_ms = (time.perf_counter() - t0) * 1000

                    if resp.status == 429:
                        if rl_count >= cfg.rate_limit_retries:
                            return ClaimResult(username, False, check_ms, attempts,
                                               "max rate-limit retries exceeded")
                        await _exponential_backoff(rl_count, cfg.rate_limit_base,
                                                   cfg.rate_limit_max)
                        rl_count += 1
                        continue

                    rl_count = 0  # reset on successful response

                    # 404 / 410 / custom "not found" codes mean the name is taken
                    # 200 typically means the name EXISTS → still taken.
                    # Adjust this logic to match the target API's convention.
                    available = resp.status == 404  # ← common REST convention

                    if not available:
                        log.debug("%s → status %d (taken) [%.1f ms]",
                                  username, resp.status, check_ms)
                        await asyncio.sleep(cfg.check_interval)
                        continue

                    log.info("[AVAILABLE] %s detected in %.1f ms – claiming NOW",
                             username, check_ms)

            except aiohttp.ClientError as exc:
                log.warning("%s check error: %s", username, exc)
                await asyncio.sleep(cfg.check_interval)
                continue

            # ── Claim (fired immediately, reuses the same TCP connection) ───
            body = {k: v.replace("{username}", username)
                    if isinstance(v, str) else v
                    for k, v in cfg.claim_body_template.items()}

            try:
                t_claim = time.perf_counter()
                claim_headers = realistic_headers(cfg.bearer_token)
                claim_headers["Content-Type"] = "application/json"

                async with session.request(
                    cfg.claim_method,
                    cfg.claim_url,
                    json=body,
                    headers=claim_headers,
                ) as resp:
                    latency_ms = (time.perf_counter() - t_claim) * 1000
                    body_text = await resp.text()

                    if resp.status in (200, 201, 204):
                        log.info("[CLAIMED] %s in %.1f ms (total attempts: %d)",
                                 username, latency_ms, attempts)
                        return ClaimResult(username, True, latency_ms, attempts)

                    log.error("[FAILED]  %s → claim returned %d: %s",
                              username, resp.status, body_text[:120])
                    return ClaimResult(username, False, latency_ms, attempts,
                                       f"HTTP {resp.status}: {body_text[:80]}")

            except aiohttp.ClientError as exc:
                latency_ms = (time.perf_counter() - t_claim) * 1000
                log.error("%s claim error: %s", username, exc)
                return ClaimResult(username, False, latency_ms, attempts, str(exc))


# ---------------------------------------------------------------------------
# Session factory  –  the keepalive connector is the primary latency lever
# ---------------------------------------------------------------------------

def build_session(cfg: Config) -> aiohttp.ClientSession:
    """
    TCPConnector settings that matter most for sub-100 ms claim latency:

      keepalive_timeout  – how long idle connections stay in the pool;
                           set high enough to cover your poll interval.
      limit              – pool size; set >= max_workers so no worker blocks
                           waiting for a free slot.
      ttl_dns_cache      – cache DNS for 5 min to skip repeated lookups.
      ssl=False          – disable cert verification ONLY on trusted internal
                           test infrastructure; never in production.
    """
    connector = aiohttp.TCPConnector(
        limit=cfg.connector_limit,
        keepalive_timeout=cfg.keepalive_timeout,
        ttl_dns_cache=300,
        enable_cleanup_closed=True,
    )
    timeout = aiohttp.ClientTimeout(
        connect=cfg.connect_timeout,
        sock_read=cfg.read_timeout,
    )
    return aiohttp.ClientSession(connector=connector, timeout=timeout)


# ---------------------------------------------------------------------------
# Entry-point
# ---------------------------------------------------------------------------

async def main() -> None:
    cfg = load_config()

    try:
        with open(cfg.usernames_file) as f:
            usernames = [line.strip() for line in f if line.strip()]
    except FileNotFoundError:
        log.error("usernames.txt not found.")
        return

    if not usernames:
        log.error("Username list is empty.")
        return

    log.info("Starting claimer: %d usernames, %d workers",
             len(usernames), cfg.max_workers)

    sem = asyncio.Semaphore(cfg.max_workers)

    async with build_session(cfg) as session:
        tasks = [
            asyncio.create_task(check_and_claim(session, name, cfg, sem))
            for name in usernames
        ]
        results: list[ClaimResult] = await asyncio.gather(*tasks)

    # ── Summary ─────────────────────────────────────────────────────────────
    claimed = [r for r in results if r.claimed]
    failed  = [r for r in results if not r.claimed]

    print("\n" + "=" * 60)
    print(f"  RESULTS  |  Claimed: {len(claimed)}  |  Failed: {len(failed)}")
    print("=" * 60)
    for r in claimed:
        print(f"  [OK] {r.username:<20}  {r.latency_ms:6.1f} ms  ({r.attempts} polls)")
    for r in failed:
        print(f"  [--] {r.username:<20}  {r.error}")
    print("=" * 60)


if __name__ == "__main__":
    asyncio.run(main())
