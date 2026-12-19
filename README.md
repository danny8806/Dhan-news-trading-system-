# Dhan Desk V2

A Dhan NSE-equity ORB execution service with PostgreSQL persistence, automatic Dhan authentication, reconnectable market feed, per-symbol execution, broker reconciliation, REST LTP stop fallback, and authenticated dashboard.

## Lifecycle

`startup → PostgreSQL schema → Dhan login/token refresh → MIS universe → CSV selection → partial instrument mapping → per-symbol feed → completed 09:15 candle → ORB tick → durable order intent → Dhan order → broker-book reconciliation → position → stop/EOD exit`

Every selected symbol must have an exact mapping before the session can be armed. After that gate passes, a stale candle, rejected order, or reconciliation error for one symbol does not block another symbol.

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
