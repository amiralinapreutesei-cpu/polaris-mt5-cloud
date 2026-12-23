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
  MT5_CLOUD_SERVER_UTC_OFFSET_MINUTES (default: offset Europe/Bucharest).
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


def build_m1_volume_rows(
    symbol: str,
    offset_seconds: int,
    bars: list[dict[str, Any]] | None,
) -> list[dict[str, Any]]:
    """Converte barre M1 del Web Terminal in righe per market_volume_ingest."""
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
                "timeframe": "M1",
                "time_utc": time_utc,
                "tick_volume": max(0, tick_volume),
                "real_volume": 0,
            }
        )
    return rows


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
        by_id = {config.symbol_id: config for config in configs}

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
        stats["sessions"] = stats.get("sessions", 0) + 1
        print(
            json.dumps(
                {
                    "ok": True,
                    "mode": "cloud-book",
                    "connected": True,
                    "build": getattr(client, "server_build", None),
                    "symbols": [config.symbol for config in configs],
                    "session": stats["sessions"],
                    "at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                }
            ),
            flush=True,
        )

        next_publish = time.monotonic()
        publish_error_at = 0.0
        last_log = time.monotonic()

        while time.monotonic() < deadline and not stop_event.is_set():
            if disconnected.is_set() or not client.is_connected:
                raise RuntimeError("Web Terminal disconnesso")

            now = time.monotonic()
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
                            "book_updates": stats.get("book_updates", 0),
                            "dirty": sum(1 for state in states.values() if state.dirty),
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

        # Seed iniziale: ultime ~65 barre M1 per avere subito uno storico live.
        seed_end = int(time.time()) + offset + 120
        seed_start = seed_end - 3900
        seed_rows: list[dict[str, Any]] = []
        for canonical, broker in mapping.items():
            try:
                bars = await client.get_rates(broker, 1, seed_start, seed_end, bar_format="standard")
                seed_rows.extend(build_m1_volume_rows(canonical, offset, bars))
            except Exception:  # noqa: BLE001
                continue
        if seed_rows:
            try:
                published = await asyncio.to_thread(
                    publish_volume_rows, url, key, token, seed_rows
                )
                stats["volume_published_total"] = (
                    stats.get("volume_published_total", 0) + published
                )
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
            if rows:
                try:
                    published = await asyncio.to_thread(
                        publish_volume_rows, url, key, token, rows
                    )
                    stats["volume_published_total"] = (
                        stats.get("volume_published_total", 0) + published
                    )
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
        "sessions": 0,
        "volume_published_total": 0,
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
                "sessions": stats.get("sessions", 0),
                "volume_published_total": stats.get("volume_published_total", 0),
                "volume_sessions": stats.get("volume_sessions", 0),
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
