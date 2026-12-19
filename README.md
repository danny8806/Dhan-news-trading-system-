# Dhan Desk V2

A Dhan NSE-equity ORB execution service with PostgreSQL persistence, automatic Dhan authentication, reconnectable market feed, per-symbol execution, broker reconciliation, REST LTP stop fallback, and authenticated dashboard.

## Lifecycle

`startup → PostgreSQL schema → Dhan login/token refresh → MIS universe → CSV selection → partial instrument mapping → per-symbol feed → completed 09:15 candle → ORB tick → durable order intent → Dhan order → broker-book reconciliation → position → stop/EOD exit`

Every selected symbol must have an exact mapping before the session can be armed. After that gate passes, a stale candle, rejected order, or reconciliation error for one symbol does not block another symbol.

## Capacity, isolation and session reset

- A session CSV accepts 1–500 symbols with any LONG/SHORT split; there is no five-per-side or ten-symbol cap.
- Opening-candle fetches stay within Dhan's five-request data budget (5 in parallel, 1-second batches) and retry failed symbols independently.
- Order dispatch uses up to 25 workers (`DHAN_ORDER_WORKERS`) and a bounded queue (`DHAN_ORDER_QUEUE_SIZE`, default 1024) that returns `BACKPRESSURE` instead of silently dropping work. Duplicate intent IDs are deduplicated in flight and in the ledger.
- Per-symbol failures are isolated at feed decode, tick validation, mapping, candle fetch, order admission, broker dispatch and reconciliation. Structured logs carry `symbol`, `stage`, `error`, `retry_count` and `final_outcome`; exception messages, URLs and credentials are never logged.
- Scheduled reset runs at 19:00 IST for the next regular session and has a 07:00 IST fallback. The ledger marker makes the reset idempotent, a newer selection saved after the marker is preserved (`SKIPPED_NEWER_SELECTION`), and open positions or live order activity block selection changes. In-memory feed/runtime cleanup runs once per target and preserves open positions and their mappings.
- Stale ticks (default 90 seconds, `DHAN_STALE_TICK_SECONDS`) and invalid prices are rejected without stopping other symbols.

## Local verification

```powershell
pip install -r requirements.txt
pytest -q
```

## Docker/VPS

Copy `.env.example` to `.env`, set all credentials and database values, then run:

```powershell
docker compose build
docker compose up -d
docker compose ps
docker compose logs --tail=200 app
```

Verify `/health` first. `/ready` becomes true only when the service, authentication, mapping, opening ranges, feed, and explicit live-switch state are valid. Deployment never enables the live switch.
