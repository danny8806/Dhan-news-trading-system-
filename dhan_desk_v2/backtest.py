"""Candle-by-candle protective-exit simulation using the live stop rules."""
from __future__ import annotations

from decimal import Decimal

from dhan_desk_v2.risk import (exit_reason, initial_protective_stop,
                               update_from_completed_candle)


def simulate_protective_exit(*, direction: str, entry: Decimal,
        opening_high: Decimal, opening_low: Decimal, settings,
        candles: list[dict], tick_size: Decimal = Decimal("0.05"),
        initial_stop: Decimal | None = None, target: Decimal | None = None) -> dict:
    """Walk post-entry OHLC bars; trail updates at each close for next bar.

    When a stop/target is crossed in one bar, STOP_FIRST is conservative. A
    gap through a stop is filled at that bar's open, otherwise at stop price.
    """
    if direction not in {"LONG", "SHORT"} or entry <= 0:
        raise ValueError("invalid simulated position")
    stop = initial_stop if initial_stop is not None else initial_protective_stop(
        direction=direction, fill=entry, opening_high=opening_high,
        opening_low=opening_low, settings=settings, tick_size=tick_size)
    if target is None and settings.target_enabled:
        from dhan_desk_v2.risk import percentage_target
        target = percentage_target(direction=direction, fill=entry,
            percent=settings.target_percent, tick_size=tick_size)
    favorable = None
    stage = 0
    for index, raw in enumerate(candles):
        try:
            op, high, low, close = (Decimal(str(raw[key])) for key in ("open", "high", "low", "close"))
        except (KeyError, TypeError, ValueError):
            continue
        if not all(x.is_finite() and x > 0 for x in (op, high, low, close)) or low > min(op, close) or high < max(op, close):
            continue
        reason = exit_reason(direction=direction, price=low if direction == "LONG" else high,
                             stop=stop, target=None)
        if reason == "STOP_LOSS":
            hit = stop
            if direction == "LONG" and op <= stop:
                hit = op
            elif direction == "SHORT" and op >= stop:
                hit = op
            return {"exit_price": hit, "reason": reason, "bar_index": index,
                    "stop_price": stop, "trail_stage": stage}
        target_hit = target is not None and (high >= target if direction == "LONG" else low <= target)
        if target_hit:
            hit = target
            if direction == "LONG" and op >= target:
                hit = op
            elif direction == "SHORT" and op <= target:
                hit = op
            return {"exit_price": hit, "reason": "TARGET", "bar_index": index,
                    "stop_price": stop, "trail_stage": stage}
        state = update_from_completed_candle(direction=direction, fill=entry,
            current_stop=stop, favorable_extreme=favorable, trail_stage=stage,
            high=high, low=low, close=close, settings=settings, tick_size=tick_size)
        stop, favorable, stage = state.stop_price, state.favorable_extreme, state.trail_stage
    return {"exit_price": (Decimal(str(candles[-1]["close"])) if candles else entry),
            "reason": "EOD", "bar_index": len(candles) - 1,
            "stop_price": stop, "trail_stage": stage}
