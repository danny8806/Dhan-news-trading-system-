# Rejected session recovery and opening-candle isolation

An authenticated read can invalidate the in-memory token between scheduled
daily logins. Previously, the login worker could sleep until the next scheduled
login even though the token had already been cleared by a rejected request.

The worker now checks local authentication state at most once per second.
This is not a broker API poll. A previously healthy session that becomes
unavailable reschedules login promptly. Healthy sessions retain their existing
08:00/pre-expiry schedule. Failed logins retain 35-second retries for the first
two failures and the existing 300-second backoff afterward. Setup/component
failure backoffs remain independent. No order submission retry is added.

Regression coverage:

- Rejected session wakes within one simulated second, rather than an hour.
- Failed recovery honors backoff instead of creating a login storm.
- Healthy sessions are not renewed every poll.
- First 1-minute opening request starts at09:16:01, not before.
- Five- and ten-symbol coordinator replays isolate timeouts, slow requests,
  missing/invalid candles, database-save failures and permanent failures.
- Healthy symbols are saved/callback-applied before a slow failing request
  completes; failed symbols alone enter the retry queue. Ten symbols retain
  five-request batches. No production credentials or broker order API is used.

Token refusal by the provider, persistent data/HTTP errors, rate limits and
provider downtime can still prevent progress. Tests do not guarantee live
broker acceptance or that tomorrow's first candle is published at09:16:01.
