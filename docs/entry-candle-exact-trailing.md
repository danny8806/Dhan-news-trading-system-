# Completed entry-candle trailing and exact dashboard prices

The first trailing bucket is the session-anchored bucket containing the fill,
not the next bucket. For example, a09:16:20 fill includes the09:16 candle's
completed close. A1m interval fetch becomes eligible at09:17:01. The same
flooring rule applies to2/3/5m trailing buckets and the same-as-ORB setting.
Only completed candles are used; a newly calculated stop cannot apply before
the close. Fetch/transport latency still delays its real-world availability.

Risk formulas remain unchanged: actual filled direction, favourable completed
CLOSE only, hold on adverse/flat close, monotonic tightening, original opposite
ORB stop from entry, no price tick rounding. Saved strategy settings are not
changed by this release. Existing position cursors are retained, not rewound
to generate historical exits retrospectively.

Positions, history, fills and quote APIs add exact decimal-string price fields.
The UI prefers those fields and formats them without cutting decimal digits;
numeric compatibility fields remain available. Monetary P&L formatting stays
at two decimals. The JavaScript cache version is updated.

The rejected-session login-wakeup fix from the preceding commit is included.
An optional owner-only session cache supports restart without requiring an
immediate second token issuance: an unexpired cached token is accepted only
after a real profile request verifies the configured account. Expired, malformed,
wrong-account, insecure-permission or rejected caches fall back to credential
login. Original expiry/creation times are retained. Normal scheduled login on
an already authenticated session still uses credentials and persists a newly
issued session atomically. Cache failure never clears an otherwise valid session.

Compose mounts `.private-session` at `/run/dhan-session`; the path is excluded
from Git and the Docker build context. Files are owner-only, tokens are never
printed, and no secret is embedded in application source or image configuration.

Regression tests cover partial fills including microseconds, both sides, all
trailing intervals, restart/cursor retention, exact database/API/UI prices,
validated session restoration and rejection, and the existing complete suite.
Broker requests in tests are fake; PostgreSQL integration uses a disposable DB.
