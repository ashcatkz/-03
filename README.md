# Username Claimer / Sniper

> **Disclaimer** – This tool is for **educational purposes** and authorised testing only.
> Using it against platforms without explicit permission likely violates their Terms of Service.
> You are solely responsible for how you use it.

High-performance async username availability checker and claimer built with Python `asyncio` + `aiohttp`.

## Features

| Feature | Implementation |
|---|---|
| Non-blocking I/O | `asyncio` event-loop + `aiohttp` |
| TCP keepalive | `TCPConnector(keepalive_timeout=…)` – eliminates per-request handshake |
| Worker pool | `asyncio.Semaphore(max_workers)` |
| Instant claim | PATCH/POST fires on the same keepalive connection |
| 429 backoff | Exponential with ±10 % jitter |
| Realistic headers | Rotating `User-Agent` pool |

## Quick Start

```bash
pip install -r requirements.txt

# 1. Edit claimer/config.yaml — set your API endpoints and bearer token
# 2. Add target usernames to claimer/usernames.txt
python claimer/claimer.py
```

## Configuration (`config.yaml`)

```yaml
check_url: "https://api.example.com/users/{username}"  # 404 = available
claim_url: "https://api.example.com/account/username"
claim_method: "PATCH"
claim_body_template:
  username: "{username}"
bearer_token: "YOUR_BEARER_TOKEN_HERE"
max_workers: 10
check_interval: 0.05   # 50 ms poll cadence
```

## Latency Optimisation — How to claim in < 100 ms

This is the core engineering challenge. Latency between "name becomes free" and "claim
request arrives at server" breaks down into:

```
total_latency = poll_interval + TTFB_check + processing + TTFB_claim
```

### 1. TCP Keepalive (biggest win)

A cold TCP + TLS handshake to a modern API adds **50–200 ms**. With a persistent
connection already in the pool the socket is warm and the claim travels on an
existing connection:

```python
connector = aiohttp.TCPConnector(
    keepalive_timeout=30,   # keep idle socket alive for 30 s
    limit=100,
)
```

Set `keepalive_timeout` > `check_interval` so the connection never goes cold
between polls.

### 2. DNS Caching

DNS resolution is cached for 5 minutes via `ttl_dns_cache=300`. Without this,
every first request to a hostname pays a resolver round-trip (~10–50 ms).

### 3. Tight Poll Interval

Poll every **50 ms** (`check_interval: 0.05`). A 1-second interval means you
could miss the window by up to 1 000 ms before you even see it.

### 4. Same-Connection Claim

Because `aiohttp` reuses connections from the pool, the claim PATCH travels on
the same socket that just received the 200/404 check response — no new handshake.

### 5. Co-locate with the API Server

Physical distance is irreplaceable. A VPS in the same data-centre region as the
API reduces one-way RTT from ~80 ms (cross-Atlantic) to < 1 ms.

### 6. Concurrency, not threads

Python threads add OS context-switch overhead. `asyncio` + `aiohttp` multiplexes
hundreds of concurrent polls in a single thread with negligible overhead. Use
`max_workers` to bound parallelism without creating OS threads.

### 7. Avoid Proxy Chains

Every proxy hop adds RTT. Only use proxies when necessary for rate-limit
distribution; when possible, go direct.

## Architecture Diagram

```
┌─────────────────────────────────────────────────────┐
│                   asyncio event-loop                │
│                                                     │
│  username_1 ──┐                                     │
│  username_2 ──┤──► Semaphore(max_workers)           │
│  username_N ──┘         │                           │
│                         ▼                           │
│              ┌──────────────────┐                   │
│              │  check_and_claim │ (coroutine)        │
│              │                  │                   │
│              │  poll → 404? ────┼──► claim PATCH    │
│              │         ↑  wait  │                   │
│              │    429? └──backoff│                  │
│              └──────────────────┘                   │
│                         │                           │
│              TCPConnector (keepalive pool)           │
│              └─ socket already open to API ──────►  │
└─────────────────────────────────────────────────────┘
```

## Output Example

```
09:14:22.001 [INFO] Starting claimer: 3 usernames, 10 workers
09:14:22.053 [INFO] [AVAILABLE] coolname detected in 52.1 ms – claiming NOW
09:14:22.091 [INFO] [CLAIMED]   coolname in 38.4 ms (total attempts: 1)

============================================================
  RESULTS  |  Claimed: 1  |  Failed: 2
============================================================
  [OK] coolname               38.4 ms  (1 polls)
  [--] exampleuser            HTTP 409: username already taken
  [--] targethandle           max rate-limit retries exceeded
============================================================
```
