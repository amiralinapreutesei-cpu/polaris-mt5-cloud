"""Polaris Aegis - MT5 Market Depth cloud bridge (read-only).

Legge il Market Depth dal MetaTrader 5 Web Terminal pubblico
(``wss://web.metatrader.app/terminal``) usando un conto DEMO MetaQuotes-Demo e
pubblica gli snapshot in Supabase con la RPC ``market_book_ingest``.

Perche' esiste:
  - il bridge desktop ``aegis_mt5_sync.py`` dipende dal PC dell'utente e dal
    terminale MT5 aperto;
  - questo bridge gira su un runner Linux always-on (GitHub Actions) e non
    richiede ne' Windows ne' un terminale locale;
  - resta in sola lettura: nessun ordine, nessuna modifica al conto.

Protocollo (build Web Terminal 6416 osservata a dicembre 2026):
  - frame cmd=23 (BOOK_PUSH): u32 entries;
  - per entry: symbol_id u32, timestamp u32 (secondi, ora server),
    millisecondi u32, flags u32 (1 = snapshot, 2 = delta), riservato u32,
    count u16;
  - per livello (21 byte): 4 byte riservati, side u8 (1 = ask, 2 = bid),
    price i64 scalato per 10^digits, volume i64 scalato per 1e8 (unita' base);
  - il volume in lotti si ottiene con volume_raw / 1e8 / contract_size.

Dipendenze: Python 3.11+, ``mt5-web-client==1.1.0``.
Configurazione via ambiente:
  SUPABASE_URL, SUPABASE_ANON_KEY, AEGIS_MT5_BRIDGE_TOKEN,
  PYMT5_LOGIN, PYMT5_PASSWORD (obbligatorie a runtime),
  PYMT5_SERVER_URI (default wss://web.metatrader.app/terminal),
  MT5_CLOUD_MAX_SECONDS (0 = infinito),
  MT5_CLOUD_BOOK_SYMBOLS (sottoinsieme opzionale, separate da virgola),
  MT5_CLOUD_SYMBOL_MAP (es. NAS100=US100),
  MT5_CLOUD_SERVER_UTC_OFFSET_MINUTES (default: offset Europe/Bucharest),
  MT5_CLOUD_H1_REFRESH_SECONDS (refresh barre H1 live, default 2, min 1).

Volumi e tick: lo stesso bridge pubblica anche:
  - barre M1 (~65 iniziali, poi aggiornate ogni secondo) e H1 (~300+ iniziali,
    poi refresh configurabile) tramite ``market_volume_ingest``;
  - tick bid/ask/last reali del Web Terminal (sottoscrizione cmd=7, push cmd=8)
    tramite ``market_tick_ingest``, cosi il prezzo live di Analysis resta
    aggiornato H24 anche a PC spento. I tick sono pubblicati a ~1 Hz e solo
    quando cambiano; i volumi invariati non vengono ripubblicati.
"""

from __future__ import annotations

import asyncio
import json
import math
import os
import signal
import struct
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

try:  # pragma: no cover - l'import viene esercitato dal runtime, non dai test puri
    from pymt5 import MT5WebClient
    from pymt5.constants import CMD_BOOK_PUSH
except Exception:  # pragma: no cover
    MT5WebClient = None  # type: ignore[assignment]
    CMD_BOOK_PUSH = 23

DEFAULT_URI = "wss://web.metatrader.app/terminal"
DEFAULT_SYMBOLS = [
    "AUDUSD",
    "EURUSD",
    "GBPJPY",
    "GBPUSD",
    "NZDUSD",
    "USDCAD",
    "USDCHF",
    "USDJPY",
    "XAUUSD",
]
DEFAULT_DEPTH = 10
MAX_DEPTH = 50
NEW_HEADER_SIZE = 22
NEW_RECORD_SIZE = 21
OLD_HEADER_SIZE = 22
OLD_LEVEL_SIZE = 16
VOLUME_SCALE = 100_000_000.0
BOOK_PUBLISH_INTERVAL_MS = 1000
H1_REFRESH_INTERVAL_SECONDS = 2.0
H1_SEED_HOURS = 480  # ~20 giorni di calendario: ~300+ barre H1 a mercato aperto
H1_LIVE_LOOKBACK_HOURS = 2  # barra H1 in formazione + 2 chiuse
MAX_VOLUME_STATE_KEYS = 5000
SNAPSHOT_INTERVAL_SECONDS = 60.0
SNAPSHOT_INITIAL_BALANCE = 10000.0
SNAPSHOT_DAILY_LOSS_PCT = 5.0
SNAPSHOT_MAX_LOSS_PCT = 10.0

# Fallback contrattuali se symbol_info non risponde: i simboli FX standard
# MetaQuotes-Demo hanno contract_size 100000, i metalli 100.
FALLBACK_CONTRACT_SIZES = {
    "XAUUSD": 100.0,
    "XAGUSD": 5000.0,
    "XPTUSD": 100.0,
    "XPDUSD": 100.0,
}


@dataclass(frozen=True)
class BookPushEntry:
    symbol_id: int
    timestamp_s: int
    timestamp_ms: int
    flags: int
    records: tuple[tuple[int, int, int], ...]
    legacy_price: bool = False


@dataclass
class SymbolConfig:
    symbol: str
    broker_symbol: str
    symbol_id: int
    digits: int
    contract_size: float


@dataclass
class BookState:
    config: SymbolConfig
    bids: dict[int, float] = field(default_factory=dict)
    asks: dict[int, float] = field(default_factory=dict)
    tick_time_ms: int | None = None
    version: int = 0
    dirty: bool = False
    has_snapshot: bool = False


@dataclass
class TickState:
    """Ultimo tick reale per simbolo, pronto per ``market_tick_ingest``."""

    config: SymbolConfig
    bid: float | None = None
    ask: float | None = None
    last: float | None = None
    tick_time_ms: int | None = None
    version: int = 0
    dirty: bool = False


def _u16(body: bytes, offset: int) -> int:
    return struct.unpack_from("<H", body, offset)[0]


def _u32(body: bytes, offset: int) -> int:
    return struct.unpack_from("<I", body, offset)[0]


def _i64(body: bytes, offset: int) -> int:
    return struct.unpack_from("<q", body, offset)[0]


def _parse_new_book_push(body: bytes) -> list[BookPushEntry] | None:
    """Parser del formato build 6416 (snapshot/delta). None se non combacia."""
    if len(body) < 4 + NEW_HEADER_SIZE:
        return None
    total = _u32(body, 0)
    if total < 1 or total > 64:
        return None
    pos = 4
    entries: list[BookPushEntry] = []
    for _ in range(total):
        if pos + NEW_HEADER_SIZE > len(body):
            return None
        symbol_id = _u32(body, pos)
        timestamp_s = _u32(body, pos + 4)
        timestamp_ms = _u32(body, pos + 8)
        flags = _u32(body, pos + 12)
        count = _u16(body, pos + 20)
        pos += NEW_HEADER_SIZE
        if symbol_id <= 0 or flags not in (1, 2) or count > 500:
            return None
        if pos + count * NEW_RECORD_SIZE > len(body):
            return None
        records: list[tuple[int, int, int]] = []
        for _ in range(count):
            record = body[pos : pos + NEW_RECORD_SIZE]
            pos += NEW_RECORD_SIZE
            side = record[4]
            price_raw = _i64(record, 5)
            volume_raw = _i64(record, 13)
            if side > 8:
                return None
            if abs(price_raw) > 10**15 or abs(volume_raw) > 10**18:
                return None
            records.append((side, price_raw, volume_raw))
        entries.append(
            BookPushEntry(
                symbol_id=symbol_id,
                timestamp_s=timestamp_s,
                timestamp_ms=timestamp_ms,
                flags=flags,
                records=tuple(records),
            )
        )
    if pos != len(body):
        return None
    return entries


def _parse_old_book_push(body: bytes) -> list[BookPushEntry] | None:
    """Parser di compatibilita' per il formato build <= 6320 (solo snapshot).

    Vecchio layout: u32 entries; per entry header 22 byte
    (symbol_id u32, campo1 i32, campo2 i32, bid_count u32, ask_count u32,
    flags u16) e livelli da 16 byte (price f64, volume i64) bids poi asks.
    """
    if len(body) < 4 + OLD_HEADER_SIZE:
        return None
    total = _u32(body, 0)
    if total < 1 or total > 64:
        return None
    pos = 4
    entries: list[BookPushEntry] = []
    for _ in range(total):
        if pos + OLD_HEADER_SIZE > len(body):
            return None
        symbol_id = _u32(body, pos)
        timestamp_s = _u32(body, pos + 4)
        bid_count = _u32(body, pos + 12)
        ask_count = _u32(body, pos + 16)
        pos += OLD_HEADER_SIZE
        if symbol_id <= 0 or bid_count > 500 or ask_count > 500:
            return None
        level_count = bid_count + ask_count
        if pos + level_count * OLD_LEVEL_SIZE > len(body):
            return None
        records: list[tuple[int, int, int]] = []
        for index in range(level_count):
            price_f, volume_raw = struct.unpack_from("<dq", body, pos)
            pos += OLD_LEVEL_SIZE
            if not math.isfinite(price_f) or price_f <= 0:
                continue
            # Il prezzo float viene normalizzato a intero tramite i digits
            # solo a valle; qui conserviamo un int compatibile (1e8).
            side = 2 if index < bid_count else 1
            records.append((side, int(round(price_f * 1e8)), int(volume_raw)))
        entries.append(
            BookPushEntry(
                symbol_id=symbol_id,
                timestamp_s=timestamp_s,
                timestamp_ms=0,
                flags=1,
                records=tuple(records),
                legacy_price=True,
            )
        )
    if pos != len(body):
        return None
    return entries


def parse_book_push(body: bytes) -> list[BookPushEntry]:
    """Decodifica un frame cmd=23; lista vuota se non riconoscibile."""
    if not isinstance(body, (bytes, bytearray)) or not body:
        return []
    raw = bytes(body)
    parsed = _parse_new_book_push(raw)
    if parsed is not None:
        return parsed
    old = _parse_old_book_push(raw)
    return old if old is not None else []


def resolve_symbol_map(
    canonical_symbols: list[str],
    available_symbols: list[str],
    explicit: dict[str, str] | None = None,
) -> dict[str, str]:
    normalized = {name.upper(): name for name in available_symbols}
    mapping: dict[str, str] = {}
    explicit = explicit or {}
    for canonical in canonical_symbols:
        symbol = canonical.strip().upper()
        if not symbol:
            continue
        if symbol in explicit:
            wanted = explicit[symbol]
            broker = wanted if wanted in available_symbols else normalized.get(wanted.upper())
        else:
            broker = symbol if symbol in available_symbols else normalized.get(symbol)
        if broker:
            mapping[symbol] = broker
    return mapping


def parse_symbol_map(raw: str) -> dict[str, str]:
    result: dict[str, str] = {}
    for item in raw.split(","):
        if "=" not in item:
            continue
        canonical, broker = item.split("=", 1)
        canonical = canonical.strip().upper()
        broker = broker.strip()
        if canonical and broker:
            result[canonical] = broker
    return result


def default_contract_size(symbol: str) -> float:
    normalized = symbol.strip().upper()
    if normalized in FALLBACK_CONTRACT_SIZES:
        return FALLBACK_CONTRACT_SIZES[normalized]
    if normalized.endswith("USD") and len(normalized) == 6:
        return 100_000.0
    return 1.0


def server_offset_seconds(now: datetime | None = None) -> int:
    raw = (os.environ.get("MT5_CLOUD_SERVER_UTC_OFFSET_MINUTES") or "").strip()
    if raw:
        try:
            return int(round(float(raw) * 60))
        except ValueError:
            pass
    try:
        moment = now or datetime.now(timezone.utc)
        offset = moment.astimezone(ZoneInfo("Europe/Bucharest")).utcoffset()
        if offset is not None:
            return int(offset.total_seconds())
    except Exception:  # noqa: BLE001
        pass
    return 7200


def apply_book_entry(
    state: BookState,
    entry: BookPushEntry,
    offset_seconds: int,
) -> bool:
    """Applica un entry di book (snapshot o delta) allo stato. True se cambiato."""
    if entry.flags not in (1, 2):
        return False
    snapshot = entry.flags == 1
    if snapshot:
        state.bids.clear()
        state.asks.clear()
        state.has_snapshot = True
    elif not state.has_snapshot:
        # Delta senza snapshot iniziale (es. dopo riconnessione): ignora.
        return False

    changed = False
    multiplier = state.config.contract_size
    for side, price_raw, volume_raw in entry.records:
        if price_raw <= 0:
            continue
        if entry.legacy_price:
            # Old parser stored price*1e8; converti in tick interi.
            price_int = int(round(price_raw / 1e8 * (10 ** state.config.digits)))
        else:
            price_int = price_raw
        if side == 1:
            target = state.asks
        elif side == 2:
            target = state.bids
        else:
            continue
        volume_lots = volume_raw / VOLUME_SCALE / multiplier if multiplier > 0 else 0.0
        if snapshot:
            if volume_lots <= 0:
                continue
            target[price_int] = target.get(price_int, 0.0) + volume_lots
            changed = True
        else:
            if volume_raw == 0:
                continue
            current = target.get(price_int, 0.0)
            updated = current + volume_lots
            if updated <= 1e-9:
                if price_int in target:
                    del target[price_int]
                    changed = True
            else:
                target[price_int] = updated
                changed = True

    if not changed:
        return False
    raw_ms = entry.timestamp_s * 1000 + entry.timestamp_ms
    if raw_ms > 0:
        state.tick_time_ms = raw_ms - offset_seconds * 1000
    state.version += 1
    state.dirty = True
    return True


def prune_levels(levels: dict[int, float], depth: int, best_is_highest: bool) -> list[tuple[int, float]]:
    items = [
        (price, volume)
        for price, volume in levels.items()
        if price > 0 and math.isfinite(volume) and volume > 0
    ]
    items.sort(key=lambda item: item[0], reverse=best_is_highest)
    return items[: max(1, min(MAX_DEPTH, depth))]


def build_book_row(state: BookState, depth: int = DEFAULT_DEPTH) -> dict[str, Any] | None:
    config = state.config
    scale = 10 ** max(0, config.digits)
    bids_levels = prune_levels(state.bids, depth, best_is_highest=True)
    asks_levels = prune_levels(state.asks, depth, best_is_highest=False)
    bids = [
        {"price": round(price / scale, config.digits), "volume": round(volume, 8)}
        for price, volume in bids_levels
    ]
    asks = [
        {"price": round(price / scale, config.digits), "volume": round(volume, 8)}
        for price, volume in asks_levels
    ]
    if not bids and not asks:
        return None

    spread = None
    mid = None
    if bids and asks:
        best_bid = bids[0]["price"]
        best_ask = asks[0]["price"]
        spread = round(best_ask - best_bid, 8)
        mid = round((best_bid + best_ask) / 2.0, 8)

    tick_time = None
    if state.tick_time_ms is not None:
        try:
            tick_time = (
                datetime.fromtimestamp(state.tick_time_ms / 1000.0, tz=timezone.utc)
                .isoformat(timespec="milliseconds")
                .replace("+00:00", "Z")
            )
        except (OverflowError, OSError, ValueError):
            tick_time = None

    return {
        "symbol": config.symbol,
        "broker_symbol": config.broker_symbol,
        "bids": bids,
        "asks": asks,
        "spread": spread,
        "mid": mid,
        "tick_time": tick_time,
        "source": "mt5-cloud",
    }


def _positive_price(value: Any) -> float | None:
    try:
        price = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(price) or price <= 0:
        return None
    return price


def book_mid_price(state: BookState) -> float | None:
    """Mid price reale dal book (stessa scala del bridge), None se non pronto."""
    if not state.has_snapshot or not state.bids or not state.asks:
        return None
    scale = float(10 ** max(0, int(state.config.digits or 0)))
    if scale <= 0:
        return None
    best_bid = max(state.bids) / scale
    best_ask = min(state.asks) / scale
    if best_bid <= 0 or best_ask <= 0 or best_ask < best_bid:
        return None
    return (best_bid + best_ask) / 2.0


def tick_prices_plausible(state: BookState, tick: dict[str, Any]) -> bool:
    """Scarta tick con prezzi incoerenti rispetto al book (es. scala errata).

    Il book e' la reference verificata contro il feed live: un tick che si
    discosta oltre il 50% dal mid viene scartato e conteggiato, evitando di
    pubblicare prezzi corrotti se il formato tick del Web Terminal cambia.
    """
    mid = book_mid_price(state)
    if mid is None:
        return False
    prices = [
        _positive_price(tick.get(key))
        for key in ("bid", "ask", "last")
    ]
    valid = [price for price in prices if price is not None]
    if not valid:
        return False
    return all(0.5 <= price / mid <= 2.0 for price in valid)


def apply_tick_record(state: TickState, tick: dict[str, Any], offset_seconds: int) -> bool:
    """Aggiorna lo stato tick con un record pymt5 (prezzi gia' normalizzati).

    I push MT5 possono essere parziali: i campi assenti/zero mantengono il
    valore precedente. Restituisce True se almeno un dato utile e' cambiato.
    """
    if not isinstance(tick, dict):
        return False
    bid = _positive_price(tick.get("bid"))
    ask = _positive_price(tick.get("ask"))
    last = _positive_price(tick.get("last"))
    changed = False
    if bid is not None and bid != state.bid:
        state.bid = bid
        changed = True
    if ask is not None and ask != state.ask:
        state.ask = ask
        changed = True
    if last is not None and last != state.last:
        state.last = last
        changed = True

    raw_time_ms = 0
    try:
        raw_time_ms = int(float(tick.get("tick_time_ms") or 0))
    except (TypeError, ValueError):
        raw_time_ms = 0
    if raw_time_ms <= 0:
        try:
            raw_time_ms = int(float(tick.get("tick_time") or 0)) * 1000
        except (TypeError, ValueError):
            raw_time_ms = 0
    if raw_time_ms > 0:
        utc_ms = raw_time_ms - int(offset_seconds) * 1000
        if utc_ms != state.tick_time_ms:
            state.tick_time_ms = utc_ms
            changed = True

    if not changed:
        return False
    if state.bid is None and state.ask is None and state.last is None:
        return False
    state.version += 1
    state.dirty = True
    return True


def build_tick_row(state: TickState) -> dict[str, Any] | None:
    """Converte lo stato tick in una riga per ``market_tick_ingest``."""
    if state.bid is None and state.ask is None and state.last is None:
        return None
    digits = max(0, int(state.config.digits or 0))

    def rounded(value: float | None) -> float | None:
        if value is None:
            return None
        return round(value, digits) if digits > 0 else value

    bid = rounded(state.bid)
    ask = rounded(state.ask)
    last = rounded(state.last)
    spread = None
    if bid is not None and ask is not None and ask >= bid:
        spread = round(ask - bid, 8)

    tick_time = None
    if state.tick_time_ms is not None:
        try:
            tick_time = (
                datetime.fromtimestamp(state.tick_time_ms / 1000.0, tz=timezone.utc)
                .isoformat(timespec="milliseconds")
                .replace("+00:00", "Z")
            )
        except (OverflowError, OSError, ValueError):
            tick_time = None

    return {
        "symbol": state.config.symbol,
        "broker_symbol": state.config.broker_symbol,
        "bid": bid,
        "ask": ask,
        "last": last,
        "spread": spread,
        "tick_time": tick_time,
        "source": "mt5-cloud",
    }


def volume_row_key(row: dict[str, Any]) -> tuple[str, str, str]:
    return (
        str(row.get("symbol") or "").strip().upper(),
        str(row.get("timeframe") or "M1").strip().upper() or "M1",
        str(row.get("time_utc") or "").strip(),
    )


def volume_row_value(row: dict[str, Any]) -> tuple[int, int]:
    try:
        tick_volume = int(row.get("tick_volume") or 0)
    except (TypeError, ValueError):
        tick_volume = 0
    try:
        real_volume = int(row.get("real_volume") or 0)
    except (TypeError, ValueError):
        real_volume = 0
    return tick_volume, real_volume


def filter_changed_volume_rows(
    rows: list[dict[str, Any]],
    published: dict[tuple[str, str, str], tuple[int, int]],
) -> list[dict[str, Any]]:
    """Tiene solo le barre nuove o con volume modificato rispetto all'ultimo invio."""
    latest: dict[tuple[str, str, str], dict[str, Any]] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        key = volume_row_key(row)
        if not key[0] or not key[2]:
            continue
        latest.pop(key, None)
        latest[key] = row
    changed: list[dict[str, Any]] = []
    for key, row in latest.items():
        if published.get(key) == volume_row_value(row):
            continue
        changed.append(row)
    return changed


def remember_volume_rows(
    published: dict[tuple[str, str, str], tuple[int, int]],
    rows: list[dict[str, Any]],
    max_keys: int = MAX_VOLUME_STATE_KEYS,
) -> None:
    """Memorizza l'ultimo volume pubblicato per barra, con limite LRU semplice."""
    for row in rows:
        if not isinstance(row, dict):
            continue
        key = volume_row_key(row)
        if not key[0] or not key[2]:
            continue
        published.pop(key, None)
        published[key] = volume_row_value(row)
    while len(published) > max(1, max_keys):
        oldest = next(iter(published))
        published.pop(oldest, None)


def _env_flag(name: str, default: bool) -> bool:
    raw = (os.environ.get(name) or "").strip().lower()
    if not raw:
        return default
    if raw in ("0", "false", "no", "off"):
        return False
    if raw in ("1", "true", "yes", "on"):
        return True
    return default


def _env_int(name: str, default: int) -> int:
    raw = (os.environ.get(name) or "").strip()
    if not raw:
        return default
    try:
        return int(float(raw))
    except ValueError:
        return default


def _env_float(name: str, default: float) -> float:
    raw = (os.environ.get(name) or "").strip()
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError:
        return default
    return value if math.isfinite(value) else default


def h1_refresh_seconds() -> float:
    """Intervallo di refresh delle barre H1 live (default 2s, minimo 1s)."""
    return max(
        1.0,
        _env_float("MT5_CLOUD_H1_REFRESH_SECONDS", H1_REFRESH_INTERVAL_SECONDS),
    )


def _http_json(
    method: str,
    url: str,
    headers: dict[str, str],
    body: dict[str, Any] | None = None,
    timeout: float = 12.0,
) -> Any:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    request = Request(url, data=data, headers=headers, method=method)
    try:
        with urlopen(request, timeout=timeout) as response:  # noqa: S310 - URL configurato
            raw = response.read().decode("utf-8")
            return json.loads(raw) if raw else None
    except HTTPError as exc:
        detail = ""
        try:
            detail = exc.read().decode("utf-8")[:200]
        except Exception:  # noqa: BLE001
            pass
        raise RuntimeError(f"HTTP {exc.code} {detail}".strip()) from exc
    except URLError as exc:
        raise RuntimeError(f"network_error {exc.reason}") from exc


def supabase_config() -> tuple[str, str, str]:
    url = (os.environ.get("SUPABASE_URL") or "").strip().rstrip("/")
    key = (os.environ.get("SUPABASE_ANON_KEY") or "").strip()
    token = (os.environ.get("AEGIS_MT5_BRIDGE_TOKEN") or "").strip()
    if not url or "INCOLLA" in url.upper() or not url.startswith("https://"):
        raise RuntimeError("SUPABASE_URL mancante o non valido")
    if not key or "INCOLLA" in key.upper():
        raise RuntimeError("SUPABASE_ANON_KEY mancante o non valido")
    if not token or "INCOLLA" in token.upper():
        raise RuntimeError("AEGIS_MT5_BRIDGE_TOKEN mancante o non valido")
    return url, key, token


def fetch_cloud_symbols(url: str, key: str, token: str) -> list[str]:
    headers = {
        "apikey": key,
        "Authorization": f"Bearer {key}",
        "Content-Type": "application/json",
    }
    try:
        result = _http_json(
            "POST",
            f"{url}/rest/v1/rpc/market_tick_symbols",
            headers,
            {"p_token": token},
        )
        symbols = [
            str(item.get("symbol") or "").strip().upper()
            for item in (result if isinstance(result, list) else [])
            if isinstance(item, dict)
        ]
        cleaned = [symbol for symbol in dict.fromkeys(symbols) if symbol]
        return cleaned or list(DEFAULT_SYMBOLS)
    except Exception as exc:  # noqa: BLE001
        print(
            json.dumps(
                {"ok": False, "mode": "cloud-book", "warning": f"market_tick_symbols: {exc}"}
            ),
            flush=True,
        )
        return list(DEFAULT_SYMBOLS)


def publish_book_rows(
    url: str,
    key: str,
    token: str,
    rows: list[dict[str, Any]],
) -> int:
    if not rows:
        return 0
    headers = {
        "apikey": key,
        "Authorization": f"Bearer {key}",
        "Content-Type": "application/json",
    }
    result = _http_json(
        "POST",
        f"{url}/rest/v1/rpc/market_book_ingest",
        headers,
        {"p_token": token, "p_books": rows},
    )
    if not isinstance(result, dict) or not result.get("ok"):
        raise RuntimeError(f"market_book_ingest non riuscito: {result}")
    return int(result.get("count") or 0)


def publish_tick_rows(
    url: str,
    key: str,
    token: str,
    rows: list[dict[str, Any]],
) -> int:
    if not rows:
        return 0
    headers = {
        "apikey": key,
        "Authorization": f"Bearer {key}",
        "Content-Type": "application/json",
    }
    total = 0
    for index in range(0, len(rows), 100):
        chunk = rows[index : index + 100]
        result = _http_json(
            "POST",
            f"{url}/rest/v1/rpc/market_tick_ingest",
            headers,
            {"p_token": token, "p_ticks": chunk},
        )
        if not isinstance(result, dict) or not result.get("ok"):
            raise RuntimeError(f"market_tick_ingest non riuscito: {result}")
        total += int(result.get("count") or len(chunk))
    return total


def _safe_float(value: Any, default: float = 0.0) -> float:
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return default
    return parsed if math.isfinite(parsed) else default


def _iso_from_server_epoch(value: Any, offset_seconds: int) -> str | None:
    try:
        raw = int(float(value or 0))
    except (TypeError, ValueError):
        return None
    if raw <= 0:
        return None
    try:
        return (
            datetime.fromtimestamp(raw - int(offset_seconds), tz=timezone.utc)
            .isoformat(timespec="seconds")
            .replace("+00:00", "Z")
        )
    except (OverflowError, OSError, ValueError):
        return None


def _cloud_position_row(position: dict[str, Any], offset_seconds: int) -> dict[str, Any] | None:
    if not isinstance(position, dict):
        return None
    symbol = str(position.get("trade_symbol") or position.get("symbol") or "").strip().upper()
    if not symbol:
        return None
    action_raw = position.get("trade_action", position.get("type", 0))
    try:
        side = "buy" if int(action_raw or 0) == 0 else "sell"
    except (TypeError, ValueError):
        side = "buy"
    volume_raw = _safe_float(position.get("trade_volume") or position.get("volume"))
    volume = volume_raw / VOLUME_SCALE if volume_raw > 0 else 0.0
    price_open = _safe_float(position.get("price_open"))
    price_current = _safe_float(position.get("price_close")) or price_open
    return {
        "ticket": int(_safe_float(position.get("position_id") or position.get("ticket") or 0)),
        "symbol": symbol,
        "side": side,
        "volume": round(volume, 4),
        "price_open": price_open,
        "price_current": price_current,
        "sl": _safe_float(position.get("sl")),
        "tp": _safe_float(position.get("tp")),
        "profit": round(_safe_float(position.get("profit")), 2),
        "swap": round(_safe_float(position.get("storage") or position.get("swap")), 2),
        "time": _iso_from_server_epoch(position.get("time_create"), offset_seconds) or "",
        "comment": str(position.get("comment") or "")[:120],
    }


def build_cloud_mt5_payload(
    login: int,
    account: dict[str, Any],
    positions: list[dict[str, Any]] | None = None,
    orders: list[dict[str, Any]] | None = None,
    offset_seconds: int = 0,
    *,
    now: datetime | None = None,
    initial_balance: float = SNAPSHOT_INITIAL_BALANCE,
    daily_loss_pct: float = SNAPSHOT_DAILY_LOSS_PCT,
    max_loss_pct: float = SNAPSHOT_MAX_LOSS_PCT,
) -> dict[str, Any]:
    """Costruisce il payload aegis_mt5_ingest dall'account Web Terminal (read-only)."""
    captured = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    balance = _safe_float(account.get("balance"))
    credit = _safe_float(account.get("credit"))
    profit = _safe_float(account.get("profit") if account.get("profit") is not None else account.get("acc_profit"))
    equity = _safe_float(account.get("equity"), balance + credit + profit)
    if equity == 0.0:
        equity = balance + credit + profit
    margin = _safe_float(account.get("margin"))
    margin_free = _safe_float(account.get("margin_free"), equity - margin)
    margin_level = _safe_float(account.get("margin_level"))
    leverage = int(_safe_float(account.get("leverage") or account.get("margin_leverage")))
    currency = str(account.get("currency") or account.get("account_currency") or "USD").strip() or "USD"
    name = str(account.get("name") or account.get("account_name") or "Conto Demo MetaQuotes").strip()
    server = str(account.get("server") or account.get("server_name") or "MetaQuotes-Demo").strip()
    company = str(account.get("company") or "MetaQuotes Ltd.").strip()

    position_rows = [
        row
        for row in (_cloud_position_row(item, offset_seconds) for item in (positions or []))
        if row is not None
    ]
    order_rows = [
        row
        for row in (_cloud_position_row(item, offset_seconds) for item in (orders or []))
        if row is not None
    ]
    floating = round(sum(_safe_float(row.get("profit")) + _safe_float(row.get("swap")) for row in position_rows), 2)
    initial = max(1.0, _safe_float(initial_balance, SNAPSHOT_INITIAL_BALANCE))
    daily_pct = max(0.1, min(_safe_float(daily_loss_pct, SNAPSHOT_DAILY_LOSS_PCT), 100.0))
    max_pct = max(0.1, min(_safe_float(max_loss_pct, SNAPSHOT_MAX_LOSS_PCT), 100.0))
    daily_loss = max(0.0, balance - equity)
    total_loss = max(0.0, initial - equity)
    daily_limit = initial * daily_pct / 100.0
    max_limit = initial * max_pct / 100.0

    def percent(value: float) -> float:
        return round(value / initial * 100.0, 2)

    note = "Approssimato: snapshot read-only dal Web Terminal MetaQuotes-Demo (bridge cloud)."
    return {
        "captured_at": captured.isoformat(timespec="seconds").replace("+00:00", "Z"),
        "account_login": int(login),
        "account_name": name[:80],
        "server": server[:80],
        "company": company[:80],
        "currency": currency[:8],
        "balance": round(balance, 2),
        "equity": round(equity, 2),
        "margin": round(margin, 2),
        "margin_free": round(margin_free, 2),
        "margin_level": round(margin_level, 2),
        "leverage": max(0, leverage),
        "profit": round(profit, 2),
        "initial_balance": round(initial, 2),
        "positions": position_rows,
        "orders": order_rows,
        "closed_trades": [],
        "open_positions": [],
        "pnl_today": {
            "time": captured.isoformat(timespec="seconds"),
            "realized_today": 0.0,
            "floating": floating,
            "total_today": floating,
            "balance": round(balance, 2),
            "equity": round(equity, 2),
            "currency": currency[:8],
            "server": server[:80],
            "open_positions": len(position_rows),
            "note": note,
        },
        "risk_snapshot": {
            "initial_balance": round(initial, 2),
            "balance": round(balance, 2),
            "equity": round(equity, 2),
            "realized_today": 0.0,
            "floating": floating,
            "daily_loss": round(daily_loss, 2),
            "daily_loss_limit": round(daily_limit, 2),
            "daily_loss_used_pct": percent(daily_loss),
            "daily_limit_pct": daily_pct,
            "daily_buffer": round(max(0.0, daily_limit - daily_loss), 2),
            "total_loss": round(total_loss, 2),
            "total_loss_limit": round(max_limit, 2),
            "total_loss_used_pct": percent(total_loss),
            "max_limit_pct": max_pct,
            "total_buffer": round(max(0.0, max_limit - total_loss), 2),
            "open_positions": len(position_rows),
            "note": note,
        },
        "terminal": {
            "connected": True,
            "name": "Polaris MT5 Cloud",
            "server": server[:80],
            "company": company[:80],
            "build": int(_safe_float(account.get("server_build"))),
            "trade_allowed": False,
            "source": "mt5-cloud",
        },
        "source": "mt5-cloud",
    }


def publish_mt5_snapshot(
    url: str,
    key: str,
    token: str,
    payload: dict[str, Any],
) -> int:
    headers = {
        "apikey": key,
        "Authorization": f"Bearer {key}",
        "Content-Type": "application/json",
    }
    result = _http_json(
        "POST",
        f"{url}/rest/v1/rpc/aegis_mt5_ingest",
        headers,
        {"p_token": token, "p_payload": payload},
    )
    if not isinstance(result, dict) or not result.get("ok"):
        raise RuntimeError(f"aegis_mt5_ingest non riuscito: {result}")
    return int(result.get("id") or 0)


def build_volume_rows(
    symbol: str,
    offset_seconds: int,
    bars: list[dict[str, Any]] | None,
    timeframe: str = "M1",
) -> list[dict[str, Any]]:
    """Converte barre del Web Terminal in righe per market_volume_ingest."""
    normalized_timeframe = (timeframe or "M1").strip().upper() or "M1"
    rows: list[dict[str, Any]] = []
    if not isinstance(bars, list):
        return rows
    for bar in bars:
        if not isinstance(bar, dict):
            continue
        try:
            raw_time = int(bar.get("time") or 0)
            tick_volume = int(bar.get("tick_volume") or 0)
        except (TypeError, ValueError):
            continue
        if raw_time <= 0:
            continue
        utc_ts = raw_time - offset_seconds
        try:
            time_utc = (
                datetime.fromtimestamp(utc_ts, tz=timezone.utc)
                .isoformat(timespec="seconds")
                .replace("+00:00", "Z")
            )
        except (OverflowError, OSError, ValueError):
            continue
        rows.append(
            {
                "symbol": symbol,
                "timeframe": normalized_timeframe,
                "time_utc": time_utc,
                "tick_volume": max(0, tick_volume),
                "real_volume": 0,
            }
        )
    return rows


def build_m1_volume_rows(
    symbol: str,
    offset_seconds: int,
    bars: list[dict[str, Any]] | None,
) -> list[dict[str, Any]]:
    """Compatibilita': barre M1 del Web Terminal."""
    return build_volume_rows(symbol, offset_seconds, bars, "M1")


def build_h1_volume_rows(
    symbol: str,
    offset_seconds: int,
    bars: list[dict[str, Any]] | None,
) -> list[dict[str, Any]]:
    """Barre H1 del Web Terminal."""
    return build_volume_rows(symbol, offset_seconds, bars, "H1")


def publish_volume_rows(
    url: str,
    key: str,
    token: str,
    rows: list[dict[str, Any]],
) -> int:
    if not rows:
        return 0
    headers = {
        "apikey": key,
        "Authorization": f"Bearer {key}",
        "Content-Type": "application/json",
    }
    total = 0
    for index in range(0, len(rows), 500):
        chunk = rows[index : index + 500]
        result = _http_json(
            "POST",
            f"{url}/rest/v1/rpc/market_volume_ingest",
            headers,
            {"p_token": token, "p_bars": chunk},
        )
        if not isinstance(result, dict) or not result.get("ok"):
            raise RuntimeError(f"market_volume_ingest non riuscito: {result}")
        total += int(result.get("count") or 0)
    return total


async def load_symbol_configs(
    client: Any,
    canonical_symbols: list[str],
    available_symbols: list[str],
    explicit_map: dict[str, str],
) -> list[SymbolConfig]:
    mapping = resolve_symbol_map(canonical_symbols, available_symbols, explicit_map)
    configs: list[SymbolConfig] = []
    for symbol, broker in mapping.items():
        info = client.get_symbol_info(broker)
        if info is None:
            continue
        contract_size = default_contract_size(symbol)
        try:
            full = await client.symbol_info(broker)
            raw_contract = full.get("contract_size") if isinstance(full, dict) else None
            if isinstance(raw_contract, (int, float)) and raw_contract > 0:
                contract_size = float(raw_contract)
        except Exception:  # noqa: BLE001
            pass
        configs.append(
            SymbolConfig(
                symbol=symbol,
                broker_symbol=broker,
                symbol_id=int(info.symbol_id),
                digits=int(info.digits),
                contract_size=contract_size,
            )
        )
    return configs


async def run_session(
    *,
    url: str,
    key: str,
    token: str,
    login: int,
    password: str,
    canonical_symbols: list[str],
    explicit_map: dict[str, str],
    depth: int,
    publish_interval_s: float,
    deadline: float,
    stop_event: asyncio.Event,
    stats: dict[str, Any],
) -> None:
    if MT5WebClient is None:
        raise RuntimeError("mt5-web-client non installato")
    offset = server_offset_seconds()
    client = MT5WebClient(
        uri=os.environ.get("PYMT5_SERVER_URI") or DEFAULT_URI,
        timeout=25.0,
        auto_reconnect=False,
        tick_price_mode="auto",
    )
    disconnected = asyncio.Event()

    def on_disconnect() -> None:  # callback pymt5
        disconnected.set()

    try:
        client.on_disconnect(on_disconnect)
    except Exception:  # noqa: BLE001
        pass

    async with client:
        await client.login(login, password)
        symbols = await client.load_symbols()
        configs = await load_symbol_configs(
            client, canonical_symbols, sorted(symbols.keys()), explicit_map
        )
        if not configs:
            raise RuntimeError("Nessun simbolo mappato disponibile sul Web Terminal")

        states: dict[int, BookState] = {
            config.symbol_id: BookState(config=config) for config in configs
        }
        tick_states: dict[int, TickState] = {
            config.symbol_id: TickState(config=config) for config in configs
        }
        by_id = {config.symbol_id: config for config in configs}

        def on_tick_push(ticks: Any) -> None:
            if not isinstance(ticks, list):
                return
            for tick in ticks:
                if not isinstance(tick, dict):
                    continue
                try:
                    symbol_id = int(tick.get("symbol_id") or 0)
                except (TypeError, ValueError):
                    continue
                state = tick_states.get(symbol_id)
                if state is None:
                    continue
                book_state = states.get(symbol_id)
                if book_state is None or not tick_prices_plausible(book_state, tick):
                    stats["tick_rejected"] = stats.get("tick_rejected", 0) + 1
                    continue
                if apply_tick_record(state, tick, offset):
                    stats["tick_updates"] = stats.get("tick_updates", 0) + 1

        def on_book_push(result: Any) -> None:
            body = getattr(result, "body", None)
            if not isinstance(body, (bytes, bytearray)):
                return
            entries = parse_book_push(bytes(body))
            if not entries:
                stats["parse_errors"] = stats.get("parse_errors", 0) + 1
                return
            for entry in entries:
                config = by_id.get(entry.symbol_id)
                if config is None:
                    continue
                state = states.get(entry.symbol_id)
                if state is None:
                    continue
                if apply_book_entry(state, entry, offset):
                    stats["book_updates"] = stats.get("book_updates", 0) + 1

        client.transport.on(CMD_BOOK_PUSH, on_book_push)
        symbol_ids = [config.symbol_id for config in configs]
        await client.subscribe_book(symbol_ids)
        ticks_enabled = False
        try:
            client.on_tick(on_tick_push)
            await client.subscribe_ticks(symbol_ids)
            ticks_enabled = True
        except Exception as exc:  # noqa: BLE001
            stats["tick_subscribe_errors"] = stats.get("tick_subscribe_errors", 0) + 1
            print(
                json.dumps(
                    {
                        "ok": False,
                        "mode": "cloud-book",
                        "warning": f"subscribe_ticks: {str(exc)[:180]}",
                    }
                ),
                flush=True,
            )
        stats["sessions"] = stats.get("sessions", 0) + 1
        print(
            json.dumps(
                {
                    "ok": True,
                    "mode": "cloud-book",
                    "connected": True,
                    "build": getattr(client, "server_build", None),
                    "symbols": [config.symbol for config in configs],
                    "ticks": ticks_enabled,
                    "session": stats["sessions"],
                    "at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                }
            ),
            flush=True,
        )

        next_publish = time.monotonic()
        publish_error_at = 0.0
        last_log = time.monotonic()
        snapshot_enabled = _env_flag("MT5_CLOUD_SNAPSHOT_ENABLED", True)
        snapshot_interval_s = max(
            10.0, _env_float("MT5_CLOUD_SNAPSHOT_INTERVAL_SECONDS", SNAPSHOT_INTERVAL_SECONDS)
        )
        next_snapshot = time.monotonic()
        snapshot_error_at = 0.0

        while time.monotonic() < deadline and not stop_event.is_set():
            if disconnected.is_set() or not client.is_connected:
                raise RuntimeError("Web Terminal disconnesso")

            now = time.monotonic()
            if snapshot_enabled and now >= next_snapshot:
                try:
                    account = await client.get_account()
                    if not isinstance(account, dict) or not account:
                        raise RuntimeError("account_info vuoto")
                    details = await client.get_positions_and_orders()
                    positions = details.get("positions", []) if isinstance(details, dict) else []
                    orders = details.get("orders", []) if isinstance(details, dict) else []
                    snapshot_payload = build_cloud_mt5_payload(
                        login,
                        account,
                        positions if isinstance(positions, list) else [],
                        orders if isinstance(orders, list) else [],
                        offset,
                        initial_balance=max(
                            1.0, _env_float("MT5_CLOUD_INITIAL_BALANCE", SNAPSHOT_INITIAL_BALANCE)
                        ),
                    )
                    await asyncio.to_thread(
                        publish_mt5_snapshot, url, key, token, snapshot_payload
                    )
                    stats["snapshot_published_total"] = (
                        stats.get("snapshot_published_total", 0) + 1
                    )
                except Exception as exc:  # noqa: BLE001
                    if now - snapshot_error_at >= 120.0:
                        snapshot_error_at = now
                        print(
                            json.dumps(
                                {
                                    "ok": False,
                                    "mode": "cloud-snapshot",
                                    "warning": f"snapshot: {str(exc)[:220]}",
                                }
                            ),
                            flush=True,
                        )
                next_snapshot = time.monotonic() + snapshot_interval_s

            if now >= next_publish:
                dirty = [state for state in states.values() if state.dirty]
                if dirty:
                    versions = {state.config.symbol_id: state.version for state in dirty}
                    rows = []
                    for state in dirty:
                        row = build_book_row(state, depth)
                        if row is not None:
                            rows.append(row)
                    if rows:
                        try:
                            published = await asyncio.to_thread(
                                publish_book_rows, url, key, token, rows
                            )
                            stats["published_total"] = stats.get("published_total", 0) + published
                            for state in dirty:
                                if state.version == versions[state.config.symbol_id]:
                                    state.dirty = False
                        except Exception as exc:  # noqa: BLE001
                            if now - publish_error_at >= 30.0:
                                publish_error_at = now
                                print(
                                    json.dumps(
                                        {
                                            "ok": False,
                                            "mode": "cloud-book",
                                            "warning": f"publish: {str(exc)[:220]}",
                                        }
                                    ),
                                    flush=True,
                                )
                if ticks_enabled:
                    dirty_ticks = [state for state in tick_states.values() if state.dirty]
                    if dirty_ticks:
                        tick_versions = {
                            state.config.symbol_id: state.version for state in dirty_ticks
                        }
                        tick_rows = []
                        for state in dirty_ticks:
                            row = build_tick_row(state)
                            if row is not None:
                                tick_rows.append(row)
                        if tick_rows:
                            try:
                                published_ticks = await asyncio.to_thread(
                                    publish_tick_rows, url, key, token, tick_rows
                                )
                                stats["ticks_published_total"] = (
                                    stats.get("ticks_published_total", 0) + published_ticks
                                )
                                for state in dirty_ticks:
                                    if state.version == tick_versions[state.config.symbol_id]:
                                        state.dirty = False
                            except Exception as exc:  # noqa: BLE001
                                if now - publish_error_at >= 30.0:
                                    publish_error_at = now
                                    print(
                                        json.dumps(
                                            {
                                                "ok": False,
                                                "mode": "cloud-tick",
                                                "warning": f"publish ticks: {str(exc)[:220]}",
                                            }
                                        ),
                                        flush=True,
                                    )
                next_publish = now + publish_interval_s

            if time.monotonic() - last_log >= 60.0:
                last_log = time.monotonic()
                print(
                    json.dumps(
                        {
                            "ok": True,
                            "mode": "cloud-book",
                            "symbols": len(states),
                            "published_total": stats.get("published_total", 0),
                            "ticks_published_total": stats.get("ticks_published_total", 0),
                            "snapshot_published_total": stats.get("snapshot_published_total", 0),
                            "book_updates": stats.get("book_updates", 0),
                            "tick_updates": stats.get("tick_updates", 0),
                            "tick_rejected": stats.get("tick_rejected", 0),
                            "ticks_enabled": ticks_enabled,
                            "dirty": sum(1 for state in states.values() if state.dirty),
                            "dirty_ticks": sum(1 for state in tick_states.values() if state.dirty),
                            "at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                        }
                    ),
                    flush=True,
                )
            await asyncio.sleep(0.05)


async def run_volume_session(
    *,
    url: str,
    key: str,
    token: str,
    login: int,
    password: str,
    canonical_symbols: list[str],
    explicit_map: dict[str, str],
    interval_s: float,
    deadline: float,
    stop_event: asyncio.Event,
    stats: dict[str, Any],
    h1_refresh_s: float = H1_REFRESH_INTERVAL_SECONDS,
) -> None:
    if MT5WebClient is None:
        raise RuntimeError("mt5-web-client non installato")
    offset = server_offset_seconds()
    client = MT5WebClient(
        uri=os.environ.get("PYMT5_SERVER_URI") or DEFAULT_URI,
        timeout=25.0,
        auto_reconnect=False,
        tick_price_mode="scaled",
        rate_bar_format="standard",
    )
    disconnected = asyncio.Event()

    def on_disconnect() -> None:
        disconnected.set()

    try:
        client.on_disconnect(on_disconnect)
    except Exception:  # noqa: BLE001
        pass

    async with client:
        await client.login(login, password)
        symbols = await client.load_symbols()
        mapping = resolve_symbol_map(canonical_symbols, sorted(symbols.keys()), explicit_map)
        if not mapping:
            raise RuntimeError("Nessun simbolo mappato per il volume live")

        # Seed iniziale: ultime ~65 barre M1 e ~300+ barre H1 (480h coprono
        # ~20 giorni di calendario) per avere subito trend e profilo reali.
        seed_end = int(time.time()) + offset + 120
        m1_seed_start = seed_end - 3900
        h1_seed_start = seed_end - H1_SEED_HOURS * 3600
        seed_rows: list[dict[str, Any]] = []
        published_volumes: dict[tuple[str, str, str], tuple[int, int]] = {}
        for canonical, broker in mapping.items():
            try:
                bars = await client.get_rates(
                    broker, 1, m1_seed_start, seed_end, bar_format="standard"
                )
                seed_rows.extend(build_m1_volume_rows(canonical, offset, bars))
            except Exception as exc:  # noqa: BLE001
                stats["volume_errors"] = stats.get("volume_errors", 0) + 1
                print(
                    json.dumps(
                        {
                            "ok": False,
                            "mode": "cloud-volume",
                            "warning": f"seed M1 {canonical}: {str(exc)[:160]}",
                        }
                    ),
                    flush=True,
                )
            try:
                h1_bars = await client.get_rates(
                    broker, 60, h1_seed_start, seed_end, bar_format="standard"
                )
                seed_rows.extend(build_h1_volume_rows(canonical, offset, h1_bars))
            except Exception as exc:  # noqa: BLE001
                stats["volume_errors"] = stats.get("volume_errors", 0) + 1
                print(
                    json.dumps(
                        {
                            "ok": False,
                            "mode": "cloud-volume",
                            "warning": f"seed H1 {canonical}: {str(exc)[:160]}",
                        }
                    ),
                    flush=True,
                )
        if seed_rows:
            try:
                published = await asyncio.to_thread(
                    publish_volume_rows, url, key, token, seed_rows
                )
                stats["volume_published_total"] = (
                    stats.get("volume_published_total", 0) + published
                )
                remember_volume_rows(published_volumes, seed_rows)
            except Exception as exc:  # noqa: BLE001
                print(
                    json.dumps(
                        {
                            "ok": False,
                            "mode": "cloud-volume",
                            "warning": f"seed publish: {str(exc)[:200]}",
                        }
                    ),
                    flush=True,
                )

        stats["volume_sessions"] = stats.get("volume_sessions", 0) + 1
        print(
            json.dumps(
                {
                    "ok": True,
                    "mode": "cloud-volume",
                    "connected": True,
                    "symbols": list(mapping),
                    "session": stats["volume_sessions"],
                    "at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                }
            ),
            flush=True,
        )

        publish_error_at = 0.0
        h1_refresh_s = (
            max(1.0, h1_refresh_s) if math.isfinite(h1_refresh_s) else H1_REFRESH_INTERVAL_SECONDS
        )
        next_h1_refresh = time.monotonic() + h1_refresh_s
        while time.monotonic() < deadline and not stop_event.is_set():
            if disconnected.is_set() or not client.is_connected:
                raise RuntimeError("Web Terminal disconnesso (volume)")
            cycle_start = time.monotonic()
            end = int(time.time()) + offset + 120
            start = end - 300  # ultimi 5 minuti: barra corrente + chiusura minuto
            rows: list[dict[str, Any]] = []
            for canonical, broker in mapping.items():
                try:
                    bars = await client.get_rates(broker, 1, start, end, bar_format="standard")
                    rows.extend(build_m1_volume_rows(canonical, offset, bars))
                except Exception as exc:  # noqa: BLE001
                    stats["volume_errors"] = stats.get("volume_errors", 0) + 1
                    if time.monotonic() - publish_error_at >= 30.0:
                        publish_error_at = time.monotonic()
                        print(
                            json.dumps(
                                {
                                    "ok": False,
                                    "mode": "cloud-volume",
                                    "warning": f"rates {canonical}: {str(exc)[:160]}",
                                }
                            ),
                            flush=True,
                        )
            if cycle_start >= next_h1_refresh:
                next_h1_refresh = cycle_start + h1_refresh_s
                h1_start = end - H1_LIVE_LOOKBACK_HOURS * 3600
                for canonical, broker in mapping.items():
                    try:
                        h1_bars = await client.get_rates(
                            broker, 60, h1_start, end, bar_format="standard"
                        )
                        rows.extend(build_h1_volume_rows(canonical, offset, h1_bars))
                    except Exception as exc:  # noqa: BLE001
                        stats["volume_errors"] = stats.get("volume_errors", 0) + 1
                        if time.monotonic() - publish_error_at >= 30.0:
                            publish_error_at = time.monotonic()
                            print(
                                json.dumps(
                                    {
                                        "ok": False,
                                        "mode": "cloud-volume",
                                        "warning": f"rates H1 {canonical}: {str(exc)[:160]}",
                                    }
                                ),
                                flush=True,
                            )
            if rows:
                changed_rows = filter_changed_volume_rows(rows, published_volumes)
                if len(changed_rows) < len(rows):
                    stats["volume_unchanged"] = stats.get("volume_unchanged", 0) + (
                        len(rows) - len(changed_rows)
                    )
                if changed_rows:
                    try:
                        published = await asyncio.to_thread(
                            publish_volume_rows, url, key, token, changed_rows
                        )
                        stats["volume_published_total"] = (
                            stats.get("volume_published_total", 0) + published
                        )
                        remember_volume_rows(published_volumes, changed_rows)
                    except Exception as exc:  # noqa: BLE001
                        if time.monotonic() - publish_error_at >= 30.0:
                            publish_error_at = time.monotonic()
                            print(
                                json.dumps(
                                    {
                                        "ok": False,
                                        "mode": "cloud-volume",
                                        "warning": f"publish: {str(exc)[:200]}",
                                    }
                                ),
                                flush=True,
                            )
            elapsed = time.monotonic() - cycle_start
            wait_for = max(0.05, interval_s - elapsed)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=wait_for)
            except asyncio.TimeoutError:
                pass


async def run_volume_loop(
    *,
    url: str,
    key: str,
    token: str,
    login: int,
    password: str,
    canonical_symbols: list[str],
    explicit_map: dict[str, str],
    interval_s: float,
    deadline: float,
    stop_event: asyncio.Event,
    stats: dict[str, Any],
    h1_refresh_s: float = H1_REFRESH_INTERVAL_SECONDS,
) -> None:
    last_error = ""
    while time.monotonic() < deadline and not stop_event.is_set():
        try:
            await run_volume_session(
                url=url,
                key=key,
                token=token,
                login=login,
                password=password,
                canonical_symbols=canonical_symbols,
                explicit_map=explicit_map,
                interval_s=interval_s,
                deadline=deadline,
                stop_event=stop_event,
                stats=stats,
                h1_refresh_s=h1_refresh_s,
            )
        except asyncio.CancelledError:
            return
        except Exception as exc:  # noqa: BLE001
            message = str(exc)[:220]
            if message != last_error:
                last_error = message
                print(
                    json.dumps({"ok": False, "mode": "cloud-volume", "error": message}),
                    flush=True,
                )
        if time.monotonic() < deadline and not stop_event.is_set():
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=4.0)
            except asyncio.TimeoutError:
                pass


async def run_cloud_bridge() -> int:
    url, key, token = supabase_config()
    login_raw = (os.environ.get("PYMT5_LOGIN") or "").strip()
    password = (os.environ.get("PYMT5_PASSWORD") or "").strip()
    if not login_raw:
        raise RuntimeError("PYMT5_LOGIN mancante")
    try:
        login = int(login_raw)
    except ValueError as exc:
        raise RuntimeError("PYMT5_LOGIN deve essere numerico") from exc
    if not password:
        raise RuntimeError("PYMT5_PASSWORD mancante")

    canonical_symbols = fetch_cloud_symbols(url, key, token)
    only = [
        item.strip().upper()
        for item in (
            os.environ.get("MT5_CLOUD_BOOK_SYMBOLS") or os.environ.get("MT5_BOOK_SYMBOLS") or ""
        ).split(",")
        if item.strip()
    ]
    if only:
        canonical_symbols = [symbol for symbol in canonical_symbols if symbol in only]
    explicit_map = parse_symbol_map(os.environ.get("MT5_CLOUD_SYMBOL_MAP") or "")
    depth = max(1, min(MAX_DEPTH, _env_int("MT5_CLOUD_BOOK_DEPTH", DEFAULT_DEPTH)))
    publish_interval_ms = max(
        250,
        min(60_000, _env_int("MT5_CLOUD_BOOK_INTERVAL_MS", BOOK_PUBLISH_INTERVAL_MS)),
    )
    publish_interval_s = publish_interval_ms / 1000.0
    volume_enabled = _env_flag("MT5_CLOUD_VOLUME_ENABLED", True)
    volume_interval_s = max(
        0.5,
        min(10.0, _env_int("MT5_CLOUD_VOLUME_INTERVAL_MS", 1000)) / 1000.0,
    )
    volume_workers = max(1, min(3, _env_int("MT5_CLOUD_VOLUME_WORKERS", 2)))
    h1_refresh_s = h1_refresh_seconds()
    max_seconds = max(0, _env_int("MT5_CLOUD_MAX_SECONDS", 0))
    deadline = time.monotonic() + max_seconds if max_seconds > 0 else math.inf

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig_name in ("SIGTERM", "SIGINT"):
        sig = getattr(signal, sig_name, None)
        if sig is None:
            continue
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except (NotImplementedError, RuntimeError):
            try:
                signal.signal(sig, lambda *_: stop_event.set())
            except Exception:  # noqa: BLE001
                pass

    stats: dict[str, Any] = {
        "published_total": 0,
        "book_updates": 0,
        "ticks_published_total": 0,
        "tick_updates": 0,
        "snapshot_published_total": 0,
        "sessions": 0,
        "volume_published_total": 0,
        "volume_unchanged": 0,
        "volume_sessions": 0,
    }

    async def book_loop() -> None:
        last_error = ""
        while time.monotonic() < deadline and not stop_event.is_set():
            try:
                await run_session(
                    url=url,
                    key=key,
                    token=token,
                    login=login,
                    password=password,
                    canonical_symbols=canonical_symbols,
                    explicit_map=explicit_map,
                    depth=depth,
                    publish_interval_s=publish_interval_s,
                    deadline=deadline,
                    stop_event=stop_event,
                    stats=stats,
                )
            except asyncio.CancelledError:
                return
            except Exception as exc:  # noqa: BLE001
                message = str(exc)[:250]
                if message != last_error:
                    last_error = message
                    print(
                        json.dumps(
                            {"ok": False, "mode": "cloud-book", "error": message},
                        ),
                        flush=True,
                    )
            if time.monotonic() < deadline and not stop_event.is_set():
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=4.0)
                except asyncio.TimeoutError:
                    pass

    tasks: list[asyncio.Task[Any]] = [asyncio.create_task(book_loop())]
    if volume_enabled and canonical_symbols:
        chunks = [canonical_symbols[i::volume_workers] for i in range(volume_workers)]
        for chunk in chunks:
            if chunk:
                tasks.append(
                    asyncio.create_task(
                        run_volume_loop(
                            url=url,
                            key=key,
                            token=token,
                            login=login,
                            password=password,
                            canonical_symbols=chunk,
                            explicit_map=explicit_map,
                            interval_s=volume_interval_s,
                            deadline=deadline,
                            stop_event=stop_event,
                            stats=stats,
                            h1_refresh_s=h1_refresh_s,
                        )
                    )
                )

    await asyncio.gather(*tasks, return_exceptions=True)

    print(
        json.dumps(
            {
                "ok": True,
                "mode": "cloud-book",
                "stopped": True,
                "published_total": stats.get("published_total", 0),
                "book_updates": stats.get("book_updates", 0),
                "ticks_published_total": stats.get("ticks_published_total", 0),
                "tick_updates": stats.get("tick_updates", 0),
                "tick_rejected": stats.get("tick_rejected", 0),
                "snapshot_published_total": stats.get("snapshot_published_total", 0),
                "sessions": stats.get("sessions", 0),
                "volume_published_total": stats.get("volume_published_total", 0),
                "volume_unchanged": stats.get("volume_unchanged", 0),
                "volume_sessions": stats.get("volume_sessions", 0),
                "h1_refresh_seconds": h1_refresh_s,
            }
        ),
        flush=True,
    )
    return 0


def main() -> int:
    try:
        return asyncio.run(run_cloud_bridge())
    except KeyboardInterrupt:
        return 0
    except Exception as exc:  # noqa: BLE001
        print(
            json.dumps({"ok": False, "mode": "cloud-book", "error": str(exc)[:300]}),
            flush=True,
        )
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
