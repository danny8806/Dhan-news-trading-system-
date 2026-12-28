"""Pure domain rules for the independent Dhan desk.

This module has no imports from the retired dashboard or News pipeline.
"""
from __future__ import annotations

import csv
import io
import re
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation, ROUND_CEILING, ROUND_FLOOR

SYMBOL = re.compile(r"[A-Z0-9&_-]{1,30}\Z")
EOD_TIME_PATTERN = r"(?:09:(?:1[7-9]|[2-5][0-9])|1[0-4]:[0-5][0-9]|15:[0-2][0-9]|15:30)"
DHAN_LATEST_MANAGED_EXIT = "15:17"
# Dhan's NSE_EQ ticker socket accepts at most 500 instruments per connection.
# There is deliberately no per-direction or ten-symbol cap.
MAX_SELECTION_SYMBOLS = 500
MAX_CSV_BYTES = 64 * 1024


def parse_selection_csv(raw: str, universe: set[str]) -> list[dict[str, str]]:
    if not isinstance(raw, str) or len(raw.encode("utf-8")) > MAX_CSV_BYTES:
        raise ValueError("CSV must be valid text no larger than 64 KB")
    try:
        rows = [r for r in csv.reader(io.StringIO(raw.lstrip("\ufeff")), strict=True)
                if any(c.strip() for c in r)]
    except csv.Error:
        raise ValueError("CSV syntax is invalid") from None
    if not rows or [c.strip().lower() for c in rows[0]] != ["symbol", "direction"]:
        raise ValueError("CSV header must be symbol,direction")
    if not 1 <= len(rows) - 1 <= MAX_SELECTION_SYMBOLS:
        raise ValueError(f"CSV must contain 1 to {MAX_SELECTION_SYMBOLS} symbols")
    result: list[dict[str, str]] = []
    seen: set[str] = set()
    for number, row in enumerate(rows[1:], 2):
        if len(row) != 2:
            raise ValueError(f"CSV row {number} must contain symbol,direction")
        symbol, direction = (part.strip().upper() for part in row)
        if not SYMBOL.fullmatch(symbol):
            raise ValueError(f"CSV row {number} has an invalid symbol")
        if symbol not in universe:
            raise ValueError(f"CSV row {number} is outside the Dhan MIS universe")
        if direction not in {"LONG", "SHORT"}:
            raise ValueError(f"CSV row {number} direction must be LONG or SHORT")
        if symbol in seen:
            raise ValueError(f"CSV repeats {symbol}")
        seen.add(symbol)
        result.append({"symbol": symbol, "direction": direction})
    return result


@dataclass(frozen=True)
class DeskSettings:
    size_mode: str = "QUANTITY"
    quantity: int = 2
    capital_per_stock: Decimal = Decimal("100000")
    trigger_mode: str = "SIGNAL_DIRECTION"
    stop_mode: str = "OFF"
    stop_percent: Decimal = Decimal("1")
    eod_time: str = "15:00"
    orb_minutes: int = 1
    trailing_candle_minutes: int = 0
    fixed_stop_enabled: bool | None = None
    opposite_orb_stop_enabled: bool | None = None
    long_stop_percent: Decimal | None = None
    short_stop_percent: Decimal | None = None
    trailing_stop_enabled: bool = False
    long_trail_percent: Decimal = Decimal("1")
    short_trail_percent: Decimal = Decimal("1")
    trail_stage_enabled: bool = True
    long_trail_stage2_percent: Decimal = Decimal("0.5")
    short_trail_stage2_percent: Decimal = Decimal("0.5")
    trail_activation_percent: Decimal = Decimal("0")
    trail_stage2_activation_percent: Decimal = Decimal("1")
    trail_reference: str = "CLOSE"
    break_even_enabled: bool = False
    break_even_percent: Decimal = Decimal("1")
    target_enabled: bool = False
    target_percent: Decimal = Decimal("1")
    same_candle_rule: str = "STOP_FIRST"

    def validate(self) -> "DeskSettings":
        if self.size_mode not in {"QUANTITY", "CAPITAL"}:
            raise ValueError("size_mode must be QUANTITY or CAPITAL")
        if self.quantity < 1 or self.quantity > 100000:
            raise ValueError("quantity must be between 1 and 100000")
        if not self.capital_per_stock.is_finite() or self.capital_per_stock <= 0:
            raise ValueError("capital_per_stock must be positive")
        if self.trigger_mode not in {"SIGNAL_DIRECTION", "FIRST_CROSS_ANY_DIRECTION"}:
            raise ValueError("unsupported ORB trigger mode")
        if self.stop_mode not in {"OFF", "ORB_HIGH_LOW", "PERCENT"}:
            raise ValueError("unsupported stop mode")
        if not self.stop_percent.is_finite() or not Decimal("0.1") <= self.stop_percent <= Decimal("20"):
            raise ValueError("stop_percent must be between 0.1 and 20")
        # Dhan's cash RMS starts at 15:20 and user exits may be rejected
        # from 15:18. Submit app-managed exits before that transition.
        if (not re.fullmatch(EOD_TIME_PATTERN, self.eod_time)
                or self.eod_time > DHAN_LATEST_MANAGED_EXIT):
            raise ValueError(f"eod_time must be between 09:17 and {DHAN_LATEST_MANAGED_EXIT} IST")
        if self.orb_minutes not in {1, 2, 3, 5}:
            raise ValueError("orb_minutes must be 1, 2, 3, or 5")
        if self.trailing_candle_minutes not in {0, 1, 2, 3, 5}:
            raise ValueError("trailing_candle_minutes must be 0 (same as ORB), 1, 2, 3, or 5")
        fixed = self.fixed_stop_enabled
        orb = self.opposite_orb_stop_enabled
        if fixed is None:
            fixed = self.stop_mode == "PERCENT"
        if orb is None:
            orb = self.stop_mode == "ORB_HIGH_LOW"
        if not isinstance(fixed, bool) or not isinstance(orb, bool):
            raise ValueError("stop enable settings must be booleans")
        if not isinstance(self.trailing_stop_enabled, bool) or not isinstance(self.trail_stage_enabled, bool):
            raise ValueError("trailing settings must be booleans")
        if not isinstance(self.break_even_enabled, bool) or not isinstance(self.target_enabled, bool):
            raise ValueError("break-even and target settings must be booleans")
        if self.trail_reference != "CLOSE":
            raise ValueError("trailing stops must use completed candle closes")
        if self.same_candle_rule != "STOP_FIRST":
            raise ValueError("same_candle_rule must be STOP_FIRST")
        for key in ("long_stop_percent", "short_stop_percent"):
            value = getattr(self, key)
            if value is not None and (not value.is_finite() or not Decimal("0.1") <= value <= Decimal("20")):
                raise ValueError(f"{key} must be between 0.1 and 20")
        if (not self.trail_activation_percent.is_finite()
                or not Decimal("0") <= self.trail_activation_percent <= Decimal("20")):
            raise ValueError("trail_activation_percent must be between 0 and 20")
        for key in ("long_trail_percent", "short_trail_percent",
                    "long_trail_stage2_percent", "short_trail_stage2_percent",
                    "trail_stage2_activation_percent", "break_even_percent",
                    "target_percent"):
            value = getattr(self, key)
            if not value.is_finite() or not Decimal("0.1") <= value <= Decimal("20"):
                raise ValueError(f"{key} must be between 0.1 and 20")
        if self.trailing_stop_enabled and self.trail_stage_enabled:
            if (self.long_trail_stage2_percent > self.long_trail_percent
                    or self.short_trail_stage2_percent > self.short_trail_percent):
                raise ValueError("stage 2 trail distance must be no wider than stage 1")
        return self


def compatible_exit_time(value: str) -> str:
    """Handle valid late exit times stored by older versions of the desk."""
    return min(value, DHAN_LATEST_MANAGED_EXIT) if re.fullmatch(EOD_TIME_PATTERN, value) else value


def orb_cross(*, previous: Decimal, current: Decimal, high: Decimal, low: Decimal,
              signal_direction: str, trigger_mode: str) -> str | None:
    """Return an entry direction only for a fresh strict boundary crossing."""
    values = (previous, current, high, low)
    if any(not value.is_finite() or value <= 0 for value in values) or low >= high:
        return None
    if trigger_mode == "SIGNAL_DIRECTION":
        if signal_direction == "LONG" and previous <= high < current:
            return "LONG"
        if signal_direction == "SHORT" and previous >= low > current:
            return "SHORT"
        return None
    if trigger_mode != "FIRST_CROSS_ANY_DIRECTION":
        raise ValueError("unsupported ORB trigger mode")
    crossed_high = previous <= high < current
    crossed_low = previous >= low > current
    if crossed_high:
        return "LONG"
    if crossed_low:
        return "SHORT"
    return None


def stop_price(*, direction: str, fill: Decimal, mode: str, percent: Decimal,
               orb_high: Decimal, orb_low: Decimal,
               tick_size: Decimal = Decimal("0.05")) -> Decimal | None:
    if mode == "OFF":
        return None
    if fill <= 0 or direction not in {"LONG", "SHORT"}:
        raise ValueError("valid filled position required")
    if mode == "ORB_HIGH_LOW":
        value = orb_low if direction == "LONG" else orb_high
    elif mode == "PERCENT":
        if not percent.is_finite() or percent <= 0 or percent >= 100:
            raise ValueError("invalid stop percentage")
        ratio = percent / Decimal(100)
        value = fill * (Decimal(1) - ratio if direction == "LONG" else Decimal(1) + ratio)
    else:
        raise ValueError("unsupported stop mode")
    if not tick_size.is_finite() or tick_size <= 0:
        raise ValueError("tick_size must be positive")
    rounding = ROUND_CEILING if direction == "LONG" else ROUND_FLOOR
    return (value / tick_size).to_integral_value(rounding=rounding) * tick_size


def protective_price(*, direction: str, fill: Decimal, percent: Decimal,
                     tick_size: Decimal) -> Decimal:
    """Build a fixed stop, rounded toward the market so risk is not widened."""
    if direction not in {"LONG", "SHORT"} or not fill.is_finite() or fill <= 0:
        raise ValueError("valid filled position required")
    if not percent.is_finite() or not Decimal("0.1") <= percent <= Decimal("20"):
        raise ValueError("invalid stop percentage")
    if not tick_size.is_finite() or tick_size <= 0:
        raise ValueError("tick_size must be positive")
    ratio = percent / Decimal(100)
    raw = fill * (Decimal(1) - ratio if direction == "LONG" else Decimal(1) + ratio)
    rounding = ROUND_CEILING if direction == "LONG" else ROUND_FLOOR
    return (raw / tick_size).to_integral_value(rounding=rounding) * tick_size


def quantity_for(price: Decimal, settings: DeskSettings) -> int:
    settings.validate()
    if settings.size_mode == "QUANTITY":
        return settings.quantity
    if not price.is_finite() or price <= 0:
        return 0
    return int(settings.capital_per_stock // price)
