"""Shared live/backtest stop rules. Only finalized candles may update trails."""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR

from dhan_desk_v2.domain import stop_price


@dataclass(frozen=True)
class TrailState:
    stop_price: Decimal | None
    favorable_extreme: Decimal | None
    trail_stage: int


def initial_protective_stop(*, direction: str, fill: Decimal, opening_high: Decimal,
                            opening_low: Decimal, settings,
                            tick_size: Decimal) -> Decimal | None:
    fixed = (settings.fixed_stop_enabled if settings.fixed_stop_enabled is not None
             else settings.stop_mode == "PERCENT")
    orb = (settings.opposite_orb_stop_enabled if settings.opposite_orb_stop_enabled is not None
           else settings.stop_mode == "ORB_HIGH_LOW")
    percent = (settings.long_stop_percent if direction == "LONG" else
               settings.short_stop_percent) or settings.stop_percent
    candidates = []
    if fixed:
        candidates.append(stop_price(direction=direction, fill=fill, mode="PERCENT",
            percent=percent, orb_high=opening_high, orb_low=opening_low, tick_size=tick_size))
    if orb:
        candidates.append(stop_price(direction=direction, fill=fill, mode="ORB_HIGH_LOW",
            percent=settings.stop_percent, orb_high=opening_high, orb_low=opening_low,
            tick_size=tick_size))
    if settings.trailing_stop_enabled and settings.trail_activation_percent == 0:
        distance = (settings.long_trail_percent if direction == "LONG"
                    else settings.short_trail_percent)
        candidates.append(stop_price(direction=direction, fill=fill, mode="PERCENT",
            percent=distance, orb_high=opening_high, orb_low=opening_low, tick_size=tick_size))
    if not candidates:
        return None
    return max(candidates) if direction == "LONG" else min(candidates)


def percentage_target(*, direction: str, fill: Decimal, percent: Decimal,
                      tick_size: Decimal) -> Decimal:
    if direction not in {"LONG", "SHORT"} or fill <= 0 or percent <= 0 or tick_size <= 0:
        raise ValueError("invalid percentage target")
    raw = fill * (Decimal(1) + percent / 100 if direction == "LONG" else
                  Decimal(1) - percent / 100)
    rounding = ROUND_CEILING if direction == "LONG" else ROUND_FLOOR
    return (raw / tick_size).to_integral_value(rounding=rounding) * tick_size


def update_from_completed_candle(*, direction: str, fill: Decimal,
        current_stop: Decimal | None, favorable_extreme: Decimal | None,
        trail_stage: int, high: Decimal, low: Decimal, close: Decimal,
        settings, tick_size: Decimal) -> TrailState:
    """Update a synthetic stop after a completed bar; new stop is next-bar active."""
    if direction not in {"LONG", "SHORT"} or fill <= 0 or low <= 0 or high < low:
        raise ValueError("invalid position or completed candle")
    if not tick_size.is_finite() or tick_size <= 0:
        raise ValueError("tick_size must be positive")
    # Favorable movement is confirmed only by the completed candle close.
    # High/low are validated above but never advance the trailing reference.
    observed = close
    extreme = observed if favorable_extreme is None else (
        max(favorable_extreme, observed) if direction == "LONG" else
        min(favorable_extreme, observed))
    favorable_pct = ((extreme - fill) / fill * 100 if direction == "LONG" else
                     (fill - extreme) / fill * 100)
    stage = trail_stage
    candidate = None
    if settings.trailing_stop_enabled and favorable_pct >= settings.trail_activation_percent:
        stage = (2 if settings.trail_stage_enabled and
                 favorable_pct >= settings.trail_stage2_activation_percent else 1)
        if stage == 2:
            distance = (settings.long_trail_stage2_percent if direction == "LONG" else
                        settings.short_trail_stage2_percent)
        else:
            distance = settings.long_trail_percent if direction == "LONG" else settings.short_trail_percent
        raw = extreme * (Decimal(1) - distance / 100 if direction == "LONG" else
                         Decimal(1) + distance / 100)
        rounding = ROUND_CEILING if direction == "LONG" else ROUND_FLOOR
        candidate = (raw / tick_size).to_integral_value(rounding=rounding) * tick_size
    if settings.break_even_enabled and favorable_pct >= settings.break_even_percent:
        rounding = ROUND_CEILING if direction == "LONG" else ROUND_FLOOR
        breakeven = (fill / tick_size).to_integral_value(rounding=rounding) * tick_size
        candidate = breakeven if candidate is None else (
            max(candidate, breakeven) if direction == "LONG" else min(candidate, breakeven))
    candidates = [value for value in (current_stop, candidate) if value is not None]
    stop = (max(candidates) if direction == "LONG" else min(candidates)) if candidates else None
    return TrailState(stop, extreme, stage)


def exit_reason(*, direction: str, price: Decimal, stop: Decimal | None,
                target: Decimal | None) -> str | None:
    """Conservative tie-break: a stop wins when stop and target both qualify."""
    stop_hit = stop is not None and (price <= stop if direction == "LONG" else price >= stop)
    if stop_hit:
        return "STOP_LOSS"
    target_hit = target is not None and (price >= target if direction == "LONG" else price <= target)
    return "TARGET" if target_hit else None
