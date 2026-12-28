# Dhan V2 lifecycle verification

Use isolated PostgreSQL and injected broker transport. Production verification
is read-only. Never call a real broker write to validate this feature.

| Stage | Cases | Required result |
| --- | --- | --- |
| Authentication | Startup, refresh, rejected candidate, timeout, account mismatch | Verified account only; safe retries; usable session retained during failed renewal |
| Settings | Every form control, long/short differences, sizing modes, disabled controls, decimals, reload | Saved values reach order and position snapshots |
| Selection | CSV parse, duplicates, invalid rows, mapping failure, lock/unlock/reset | Correct selected universe; failure isolated; open risk retained |
| Opening range | 1m and 2m, missing first/second candle, stale cached range | Complete exact opening candles; correct start time |
| Quotes | Decode errors, stale ticks, reconnect, subscription restoration | Healthy symbols continue; no duplicate entry |
| Trailing | All intervals, closed candles, next-candle activation, stages, breakeven, monotonicity, missing data | Local state persists; shared 5/s chart budget |
| Entry | Signal/any-direction, sizing, late queue, changed settings, timeout, reject | Durable intent; correct market payload; uncertain submission reconciled |
| Exits | Local stop, target, manual close, EOD without ticks | Remaining quantity only; position retained until confirmed close |
| EOD recovery | <2s, pending >2s, cancel acknowledgement, cancellation timeout/reject, fill during cancellation | Confirm terminal old order before replacement |
| Partial EOD fill | Partial before cancel, partial during cancel, prior reconciliation, missing trades | Correct remaining size and realized P&L; no reversal |
| Persistence | Restart before/after cancel and before/after replacement submission | Resume same intent; fresh correlation per replacement; uncertain write never repeated blindly |
| Concurrency | 6, 10, 25, 30 symbols; repeated timers; duplicate worker and order-update callbacks | Per-intent recovery ownership; independent exits; no duplicate orders |
| Production | Commit, image source hashes, saved settings, health, authentication, both feeds, broker books | Correct deployed image; zero test orders |

The two-second threshold schedules a broker status check and cancellation.
Network latency and broker cancellation acknowledgement determine when a
replacement can actually be submitted. Keep all exit orders as MARKET orders.

## Execution evidence — 28 December 2026

- Full suite: **620 passed**, no failures or skips, 28.04 seconds. Run in a
  throwaway PostgreSQL container on an internal network, with candidate source
  mounted read-only. All broker writes use injected transports. The test
  database and network are removed afterwards; production data is not used.
- Command inside that environment:
  `python -m pytest -p no:cacheprovider dhan_desk_v2/tests -q --tb=short`.
- **31 new EOD tests**, including the real Dhan adapter's MARKET payload,
  DELETE cancellation, replacement sizing, both directions and fill accounting.
- Separate Chrome check: **37 settings saves and reloads passed**, including
  the existing Live-ON settings lock, with zero JavaScript errors.
- One dependency warning remains: Starlette's test client deprecates its
  current `httpx` integration. It does not fail tests or affect broker requests.

## Fixes exercised

- A stalled accepted EOD exit is inspected after two seconds. Its existing
  MARKET order is cancelled; terminal broker status, trade quantities and
  remaining position must agree before a replacement MARKET order is sent.
- Partial fills reduce replacement quantity. A fill during cancellation closes
  the local trade without sending another exit. Unknown submission outcomes
  are located by correlation ID and are never blindly repeated.
- Original submission and recovery share a database advisory lock. A delayed
  original acknowledgement cannot overwrite a newer replacement.
- An independent recovery supervisor scans every 250 ms. Normal candle,
  reconciliation and dashboard work do not own this supervisor's timer.
- Cancellation attempts are durable and limited to three per broker order,
  spaced at least two seconds apart. An unconfirmed cancellation is flagged
  for intervention; status reads continue and a later terminal confirmation
  still permits recovery. Replacement attempts have distinct correlation IDs.
- Partial-exit accounting survives a restart before replacement. Prepared,
  definitely-unsent replacements can resume; uncertain writes cannot.
- Final trade archival and the EOD intent's FILLED state commit atomically.
- Recovery and replacement activity is saved for the dashboard; supervisor
  status is exposed by `/health`.

This verifies code and simulated broker behavior. It does not establish that
Dhan will accept, cancel or fill a future real order, or promise a replacement
exactly two seconds after submission when broker/network confirmation is slow.
