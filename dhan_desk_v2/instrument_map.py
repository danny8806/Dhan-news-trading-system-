"""Exact NSE cash mapping from Dhan's published instrument master."""
from __future__ import annotations

import csv
import io
from collections import Counter
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation

import requests

MASTER_URL = "https://images.dhan.co/api-data/api-scrip-master.csv"
MAX_MASTER_BYTES = 30 * 1024 * 1024


@dataclass(frozen=True)
class Instrument:
    symbol: str
    security_id: str
    exchange_segment: str = "NSE_EQ"
    instrument: str = "EQUITY"
    tick_size: Decimal = Decimal("0.05")


def _tick_size(row: dict) -> Decimal:
    raw = str(row.get("SEM_TICK_SIZE") or "").strip()
    if not raw:
        return Decimal("0.05")
    try:
        # The compact Dhan master stores SEM_TICK_SIZE in paise, whereas
        # prices/order-update tickSize use rupees. Metadata only: synthetic
        # triggers retain exact prices and do not round to this increment.
        value = Decimal(raw) / Decimal(100)
    except (InvalidOperation, TypeError, ValueError):
        return Decimal("0.05")
    return value if value.is_finite() and value > 0 else Decimal("0.05")


def parse_master(csv_text: str, selected_symbols: set[str], allowed_universe: set[str]) -> dict[str, Instrument]:
    if not selected_symbols or not selected_symbols <= allowed_universe:
        raise ValueError("Selected symbols must belong to the configured Dhan MIS universe")
    reader = csv.DictReader(io.StringIO(csv_text))
    required = {"SEM_EXM_EXCH_ID", "SEM_SEGMENT", "SEM_INSTRUMENT_NAME",
                "SEM_SMST_SECURITY_ID", "SEM_TRADING_SYMBOL"}
    if not reader.fieldnames or not required <= set(reader.fieldnames):
        raise ValueError("Dhan instrument master has an unknown schema")
    found: dict[str, list[Instrument]] = {symbol: [] for symbol in selected_symbols}
    for row in reader:
        symbol = (row.get("SEM_TRADING_SYMBOL") or "").strip().upper()
        if symbol not in found:
            continue
        if ((row.get("SEM_EXM_EXCH_ID") or "").strip().upper() != "NSE"
                or (row.get("SEM_SEGMENT") or "").strip().upper() != "E"
                or (row.get("SEM_INSTRUMENT_NAME") or "").strip().upper() != "EQUITY"):
            continue
        security_id = (row.get("SEM_SMST_SECURITY_ID") or "").strip()
        if security_id.isdecimal():
            found[symbol].append(Instrument(symbol=symbol, security_id=security_id,
                                            tick_size=_tick_size(row)))
    ambiguous = [symbol for symbol, rows in found.items() if len(rows) > 1]
    missing = [symbol for symbol, rows in found.items() if not rows]
    unique = {symbol: rows[0] for symbol, rows in found.items() if len(rows) == 1}
    id_counts = Counter(row.security_id for row in unique.values())
    duplicates = [symbol for symbol, row in unique.items() if id_counts[row.security_id] > 1]
    if ambiguous or missing or duplicates:
        detail = ", ".join([*(f"ambiguous {s}" for s in ambiguous),
                            *(f"missing {s}" for s in missing),
                            *(f"duplicate security_id {s}" for s in duplicates)])
        raise ValueError("Exact Dhan NSE_EQ mapping failed: " + detail)
    return unique


def parse_master_partial(csv_text: str, selected_symbols: set[str],
                         allowed_universe: set[str]) -> tuple[dict[str, Instrument], dict[str, str]]:
    """Resolve each selected symbol independently.

    A missing or ambiguous symbol is reported for that symbol only; valid
    mappings remain usable for feed, ORB, entry, stop-loss, and EOD handling.
    """
    if not selected_symbols <= allowed_universe:
        invalid = sorted(selected_symbols - allowed_universe)
        return {}, {symbol: "outside configured Dhan MIS universe" for symbol in invalid}
    reader = csv.DictReader(io.StringIO(csv_text))
    required = {"SEM_EXM_EXCH_ID", "SEM_SEGMENT", "SEM_INSTRUMENT_NAME",
                "SEM_SMST_SECURITY_ID", "SEM_TRADING_SYMBOL"}
    if not reader.fieldnames or not required <= set(reader.fieldnames):
        raise ValueError("Dhan instrument master has an unknown schema")
    found: dict[str, list[Instrument]] = {symbol: [] for symbol in selected_symbols}
    for row in reader:
        symbol = (row.get("SEM_TRADING_SYMBOL") or "").strip().upper()
        if symbol not in found:
            continue
        if ((row.get("SEM_EXM_EXCH_ID") or "").strip().upper() != "NSE"
                or (row.get("SEM_SEGMENT") or "").strip().upper() != "E"
                or (row.get("SEM_INSTRUMENT_NAME") or "").strip().upper() != "EQUITY"):
            continue
        security_id = (row.get("SEM_SMST_SECURITY_ID") or "").strip()
        if security_id.isdecimal():
            found[symbol].append(Instrument(symbol=symbol, security_id=security_id,
                                            tick_size=_tick_size(row)))
    mapping: dict[str, Instrument] = {}
    errors: dict[str, str] = {}
    unique = {symbol: rows[0] for symbol, rows in found.items() if len(rows) == 1}
    id_counts = Counter(row.security_id for row in unique.values())
    for symbol, rows in found.items():
        if len(rows) == 1:
            if id_counts[rows[0].security_id] > 1:
                errors[symbol] = "duplicate NSE_EQ security ID mapping"
            else:
                mapping[symbol] = rows[0]
        elif not rows:
            errors[symbol] = "exact NSE_EQ equity mapping missing"
        else:
            errors[symbol] = "exact NSE_EQ equity mapping ambiguous"
    return mapping, errors


class DhanInstrumentMaster:
    def __init__(self, session: requests.Session | None = None):
        self.session = session or requests.Session()

    def resolve(self, selected_symbols: set[str], allowed_universe: set[str]) -> dict[str, Instrument]:
        response = self.session.get(MASTER_URL, timeout=(5, 30), stream=True)
        response.raise_for_status()
        chunks: list[bytes] = []
        size = 0
        for chunk in response.iter_content(128 * 1024):
            if not chunk:
                continue
            size += len(chunk)
            if size > MAX_MASTER_BYTES:
                raise ValueError("Dhan instrument master is larger than the permitted limit")
            chunks.append(chunk)
        text = b"".join(chunks).decode("utf-8-sig", errors="strict")
        return parse_master(text, selected_symbols, allowed_universe)

    def resolve_partial(self, selected_symbols: set[str],
                        allowed_universe: set[str]) -> tuple[dict[str, Instrument], dict[str, str]]:
        response = self.session.get(MASTER_URL, timeout=(5, 30), stream=True)
        response.raise_for_status()
        chunks: list[bytes] = []
        size = 0
        for chunk in response.iter_content(128 * 1024):
            if not chunk:
                continue
            size += len(chunk)
            if size > MAX_MASTER_BYTES:
                raise ValueError("Dhan instrument master is larger than the permitted limit")
            chunks.append(chunk)
        text = b"".join(chunks).decode("utf-8-sig", errors="strict")
        return parse_master_partial(text, selected_symbols, allowed_universe)
