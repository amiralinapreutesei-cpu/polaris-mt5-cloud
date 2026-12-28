import os
import struct
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))

import aegis_mt5_cloud_bridge as cloud  # noqa: E402


def new_frame(entries):
    """Costruisce un frame BOOK_PUSH build 6416 per i test."""
    body = bytearray(struct.pack("<I", len(entries)))
    for entry in entries:
        body += struct.pack(
            "<IIIIIH",
            entry["symbol_id"],
            entry.get("ts", 1797959050),
            entry.get("ms", 520),
            entry.get("flags", 1),
            0,
            len(entry["records"]),
        )
        for side, price, volume in entry["records"]:
            body += b"\x00\x00\x00\x00" + bytes([side])
            body += struct.pack("<qq", price, volume)
    return bytes(body)


def old_frame(symbol_id, bid_count, ask_count, levels):
    body = bytearray(struct.pack("<I", 1))
    body += struct.pack(
        "<IIIIIH",
        symbol_id,
        1797959050,
        123,
        bid_count,
        ask_count,
        0,
    )
    for price, volume in levels:
        body += struct.pack("<dq", price, volume)
    return bytes(body)


class ParseBookPushTests(unittest.TestCase):
    def test_parsing_new_snapshot_e_delta(self):
        frame = new_frame(
            [
                {
                    "symbol_id": 4252,
                    "flags": 1,
                    "records": [
                        (0, 0, 0),
                        (1, 107087, 100_000_000_000_000),
                        (2, 107073, 200_000_000_000_000),
                    ],
                }
            ]
        )
        entries = cloud.parse_book_push(frame)
        self.assertEqual(len(entries), 1)
        entry = entries[0]
        self.assertEqual(entry.symbol_id, 4252)
        self.assertEqual(entry.timestamp_s, 1797959050)
        self.assertEqual(entry.timestamp_ms, 520)
        self.assertEqual(entry.flags, 1)
        self.assertFalse(entry.legacy_price)
        self.assertEqual(len(entry.records), 3)
        self.assertEqual(entry.records[1], (1, 107087, 100_000_000_000_000))

    def test_parsing_old_snapshot_compatibile(self):
        frame = old_frame(4252, 1, 1, [(1.07077, 250), (1.07079, 100)])
        entries = cloud.parse_book_push(frame)
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0].flags, 1)
        self.assertTrue(entries[0].legacy_price)
        self.assertEqual(entries[0].records[0][0], 2)  # primo livello = bid
        self.assertEqual(entries[0].records[1][0], 1)  # secondo = ask
        self.assertEqual(entries[0].records[0][1], 107077000)

    def test_frame_non_valido_o_troncato_restituisce_vuoto(self):
        valid = new_frame([{"symbol_id": 1, "records": [(1, 100, 100)]}])
        self.assertEqual(cloud.parse_book_push(b""), [])
        self.assertEqual(cloud.parse_book_push(b"\x01\x02\x03"), [])
        self.assertEqual(cloud.parse_book_push(valid[:-1]), [])
        self.assertEqual(cloud.parse_book_push(valid + b"\x00"), [])
        self.assertEqual(
            cloud.parse_book_push(
                new_frame([{"symbol_id": 1, "flags": 9, "records": [(1, 100, 100)]}])
            ),
            [],
        )


class BookStateTests(unittest.TestCase):
    def config(self, digits=5, contract=100000.0):
        return cloud.SymbolConfig(
            symbol="EURUSD",
            broker_symbol="EURUSD",
            symbol_id=4252,
            digits=digits,
            contract_size=contract,
        )

    def test_snapshot_pulisce_e_delta_applica_volume_signed(self):
        state = cloud.BookState(config=self.config())
        snapshot = cloud.BookPushEntry(
            symbol_id=4252,
            timestamp_s=1797959050,
            timestamp_ms=520,
            flags=1,
            records=(
                (1, 107087, 100_000_000_000_000),
                (2, 107073, 200_000_000_000_000),
                (2, 107072, 50_000_000_000_000),
            ),
        )
        self.assertTrue(cloud.apply_book_entry(state, snapshot, 7200))
        self.assertTrue(state.has_snapshot)
        self.assertTrue(state.dirty)
        self.assertEqual(state.asks[107087], 10.0)
        self.assertEqual(state.bids[107073], 20.0)
        self.assertEqual(state.bids[107072], 5.0)
        self.assertEqual(state.tick_time_ms, 1797959050520 - 7200 * 1000)
        self.assertEqual(state.version, 1)

        delta = cloud.BookPushEntry(
            symbol_id=4252,
            timestamp_s=1797959050,
            timestamp_ms=720,
            flags=2,
            records=(
                (2, 107073, -50_000_000_000_000),
                (2, 107072, -50_000_000_000_000),
                (1, 107086, 25_000_000_000_000),
            ),
        )
        self.assertTrue(cloud.apply_book_entry(state, delta, 7200))
        self.assertEqual(state.bids[107073], 15.0)
        self.assertNotIn(107072, state.bids)
        self.assertEqual(state.asks[107086], 2.5)
        self.assertEqual(state.version, 2)
        self.assertEqual(state.tick_time_ms, 1797959050720 - 7200 * 1000)

        unchanged = cloud.BookPushEntry(
            symbol_id=4252,
            timestamp_s=1797959050,
            timestamp_ms=800,
            flags=2,
            records=((2, 999999, -10_000_000_000_000),),
        )
        self.assertFalse(cloud.apply_book_entry(state, unchanged, 7200))
        self.assertEqual(state.version, 2)

    def test_delta_senza_snapshot_viene_ignorata(self):
        state = cloud.BookState(config=self.config())
        delta = cloud.BookPushEntry(
            symbol_id=4252,
            timestamp_s=1797959050,
            timestamp_ms=0,
            flags=2,
            records=((2, 107073, 100_000_000_000_000),),
        )
        self.assertFalse(cloud.apply_book_entry(state, delta, 7200))
        self.assertEqual(state.bids, {})

    def test_build_row_ordina_limita_e_calcola_spread_mid(self):
        state = cloud.BookState(config=self.config())
        state.bids = {107076: 3.0, 107077: 20.0, 107075: 1.0}
        state.asks = {107082: 4.0, 107079: 10.0, 107080: 2.0}
        state.tick_time_ms = 1797959050520 - 7200 * 1000
        row = cloud.build_book_row(state, depth=2)
        self.assertIsNotNone(row)
        self.assertEqual(row["symbol"], "EURUSD")
        self.assertEqual(row["source"], "mt5-cloud")
        self.assertEqual([level["price"] for level in row["bids"]], [1.07077, 1.07076])
        self.assertEqual([level["price"] for level in row["asks"]], [1.07079, 1.0708])
        self.assertEqual(row["bids"][0]["volume"], 20.0)
        self.assertAlmostEqual(row["spread"], 0.00002)
        self.assertAlmostEqual(row["mid"], 1.07078)
        self.assertEqual(row["tick_time"], "2026-12-22T15:04:10.520Z")

    def test_build_row_none_senza_livelli(self):
        state = cloud.BookState(config=self.config())
        self.assertIsNone(cloud.build_book_row(state))
        state.bids = {107077: 0.0}
        self.assertIsNone(cloud.build_book_row(state))

    def test_digits_diversi_per_metalli(self):
        state = cloud.BookState(
            config=cloud.SymbolConfig("XAUUSD", "XAUUSD", 375, 2, 100.0)
        )
        state.bids = {360666: 5.0}
        state.asks = {360712: 2.5}
        row = cloud.build_book_row(state)
        self.assertEqual(row["bids"][0]["price"], 3606.66)
        self.assertEqual(row["asks"][0]["price"], 3607.12)
        self.assertAlmostEqual(row["spread"], 0.46)
        self.assertAlmostEqual(row["mid"], 3606.89)


class ConfigAndHelpersTests(unittest.TestCase):
    def test_resolve_symbol_map_e_parse_map(self):
        mapping = cloud.resolve_symbol_map(
            ["EURUSD", "NAS100", "XAUUSD", "MISSING"],
            ["EURUSD", "XAUUSD", "US100.cash"],
            {"NAS100": "US100.cash"},
        )
        self.assertEqual(
            mapping,
            {"EURUSD": "EURUSD", "NAS100": "US100.cash", "XAUUSD": "XAUUSD"},
        )
        self.assertEqual(
            cloud.parse_symbol_map("nas100=US100.cash, EURUSD = EURUSD, bad"),
            {"NAS100": "US100.cash", "EURUSD": "EURUSD"},
        )

    def test_contract_size_fallback(self):
        self.assertEqual(cloud.default_contract_size("EURUSD"), 100000.0)
        self.assertEqual(cloud.default_contract_size("XAUUSD"), 100.0)
        self.assertEqual(cloud.default_contract_size("US30"), 1.0)

    def test_server_offset_override_e_auto(self):
        with mock.patch.dict(os.environ, {"MT5_CLOUD_SERVER_UTC_OFFSET_MINUTES": "120"}):
            self.assertEqual(cloud.server_offset_seconds(), 7200)
        with mock.patch.dict(os.environ, {"MT5_CLOUD_SERVER_UTC_OFFSET_MINUTES": "bad"}):
            value = cloud.server_offset_seconds(datetime(2026, 12, 22, tzinfo=timezone.utc))
            self.assertIn(value, (7200, 10800))
        self.assertIn(cloud.server_offset_seconds(datetime(2026, 12, 22, tzinfo=timezone.utc)), (7200, 10800))

    def test_supabase_config_rifiuta_placeholder(self):
        with mock.patch.dict(
            os.environ,
            {"SUPABASE_URL": "https://x.supabase.co", "SUPABASE_ANON_KEY": "INCOLLA_QUI", "AEGIS_MT5_BRIDGE_TOKEN": "t"},
            clear=False,
        ):
            with self.assertRaises(RuntimeError):
                cloud.supabase_config()
        with mock.patch.dict(
            os.environ,
            {"SUPABASE_URL": "https://x.supabase.co", "SUPABASE_ANON_KEY": "anon", "AEGIS_MT5_BRIDGE_TOKEN": "token"},
            clear=False,
        ):
            self.assertEqual(
                cloud.supabase_config(),
                ("https://x.supabase.co", "anon", "token"),
            )

    def test_publish_rows_chiama_rpc_e_gestisce_errore(self):
        with mock.patch.object(
            cloud, "_http_json", return_value={"ok": True, "count": 2}
        ) as http:
            count = cloud.publish_book_rows(
                "https://x.supabase.co",
                "anon",
                "token",
                [{"symbol": "EURUSD"}, {"symbol": "XAUUSD"}],
            )
        self.assertEqual(count, 2)
        http.assert_called_once()
        args = http.call_args[0]
        self.assertEqual(args[0], "POST")
        self.assertTrue(args[1].endswith("/rest/v1/rpc/market_book_ingest"))
        self.assertEqual(args[3]["p_token"], "token")
        self.assertEqual(len(args[3]["p_books"]), 2)

        with mock.patch.object(cloud, "_http_json", return_value={"ok": False}):
            with self.assertRaises(RuntimeError):
                cloud.publish_book_rows("https://x.supabase.co", "anon", "token", [{"symbol": "EURUSD"}])

    def test_build_m1_volume_rows_converte_tempo_server_in_utc(self):
        rows = cloud.build_m1_volume_rows(
            "EURUSD",
            7200,
            [
                {"time": 1798031460, "tick_volume": 12},
                {"time": 1798031520, "tick_volume": 0},
                {"time": 0, "tick_volume": 5},
                {"time": "bad", "tick_volume": 1},
            ],
        )
        self.assertEqual(len(rows), 2)
        self.assertEqual(
            rows[0],
            {
                "symbol": "EURUSD",
                "timeframe": "M1",
                "time_utc": "2026-12-23T11:11:00Z",
                "tick_volume": 12,
                "real_volume": 0,
            },
        )
        self.assertEqual(rows[1]["time_utc"], "2026-12-23T11:12:00Z")
        self.assertEqual(cloud.build_m1_volume_rows("EURUSD", 7200, None), [])

    def test_build_h1_volume_rows_e_timeframe_generico(self):
        bars = [
            {"time": 1798030800, "tick_volume": 345},
            {"time": 1798034400, "tick_volume": 0},
            {"time": 0, "tick_volume": 9},
            {"time": "bad", "tick_volume": 1},
        ]
        h1_rows = cloud.build_h1_volume_rows("EURUSD", 7200, bars)
        self.assertEqual(len(h1_rows), 2)
        self.assertEqual(
            h1_rows[0],
            {
                "symbol": "EURUSD",
                "timeframe": "H1",
                "time_utc": "2026-12-23T11:00:00Z",
                "tick_volume": 345,
                "real_volume": 0,
            },
        )
        self.assertEqual(h1_rows[1]["time_utc"], "2026-12-23T12:00:00Z")
        self.assertEqual(h1_rows[1]["tick_volume"], 0)
        generic = cloud.build_volume_rows("XAUUSD", 0, [{"time": 1798030800, "tick_volume": 7}], "h1")
        self.assertEqual(generic[0]["timeframe"], "H1")
        self.assertEqual(generic[0]["symbol"], "XAUUSD")
        self.assertEqual(generic[0]["time_utc"], "2026-12-23T13:00:00Z")
        self.assertEqual(
            cloud.build_volume_rows("EURUSD", 7200, [{"time": 1798031460, "tick_volume": 12}]),
            cloud.build_m1_volume_rows("EURUSD", 7200, [{"time": 1798031460, "tick_volume": 12}]),
        )
        self.assertEqual(cloud.build_h1_volume_rows("EURUSD", 7200, None), [])

    def test_h1_refresh_seconds_da_env_con_minimo(self):
        with mock.patch.dict(os.environ, {"MT5_CLOUD_H1_REFRESH_SECONDS": ""}):
            self.assertEqual(cloud.h1_refresh_seconds(), 2.0)
        with mock.patch.dict(os.environ, {"MT5_CLOUD_H1_REFRESH_SECONDS": "0.2"}):
            self.assertEqual(cloud.h1_refresh_seconds(), 1.0)
        with mock.patch.dict(os.environ, {"MT5_CLOUD_H1_REFRESH_SECONDS": "3.5"}):
            self.assertEqual(cloud.h1_refresh_seconds(), 3.5)
        with mock.patch.dict(os.environ, {"MT5_CLOUD_H1_REFRESH_SECONDS": "bad"}):
            self.assertEqual(cloud.h1_refresh_seconds(), 2.0)

    def test_publish_volume_rows_chiama_rpc_e_gestisce_errore(self):
        with mock.patch.object(
            cloud, "_http_json", return_value={"ok": True, "count": 3}
        ) as http:
            count = cloud.publish_volume_rows(
                "https://x.supabase.co", "anon", "token", [{"symbol": "EURUSD"}]
            )
        self.assertEqual(count, 3)
        args = http.call_args[0]
        self.assertTrue(args[1].endswith("/rest/v1/rpc/market_volume_ingest"))
        self.assertEqual(args[3]["p_token"], "token")
        with mock.patch.object(cloud, "_http_json", return_value={"ok": False}):
            with self.assertRaises(RuntimeError):
                cloud.publish_volume_rows(
                    "https://x.supabase.co", "anon", "token", [{"symbol": "EURUSD"}]
                )


    def test_tick_record_costruisce_riga_con_tempo_utc_e_prezzi_parziali(self):
        config = cloud.SymbolConfig(
            symbol="EURUSD", broker_symbol="EURUSD", symbol_id=1, digits=5, contract_size=100000.0
        )
        state = cloud.TickState(config=config)
        server_ms = int(datetime(2026, 12, 23, 14, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
        changed = cloud.apply_tick_record(
            state,
            {"bid": 1.06812, "ask": 1.0682, "last": 0, "tick_time_ms": server_ms},
            7200,
        )
        self.assertTrue(changed)
        self.assertTrue(state.dirty)
        self.assertEqual(state.version, 1)
        row = cloud.build_tick_row(state)
        self.assertEqual(row["symbol"], "EURUSD")
        self.assertEqual(row["bid"], 1.06812)
        self.assertEqual(row["ask"], 1.0682)
        self.assertIsNone(row["last"])
        self.assertAlmostEqual(row["spread"], 0.00008, places=8)
        self.assertEqual(row["tick_time"], "2026-12-23T12:00:00.000Z")
        self.assertEqual(row["source"], "mt5-cloud")
        # Push parziale: aggiorna solo il bid e conserva ask/ora precedenti.
        self.assertTrue(
            cloud.apply_tick_record(state, {"bid": 1.06815, "ask": 0, "last": 0}, 7200)
        )
        self.assertEqual(state.bid, 1.06815)
        self.assertEqual(state.ask, 1.0682)
        self.assertEqual(state.version, 2)
        # Stesso tick senza variazioni: non sporca lo stato.
        self.assertFalse(
            cloud.apply_tick_record(state, {"bid": 1.06815, "ask": 1.0682, "last": 0}, 7200)
        )
        self.assertFalse(cloud.apply_tick_record(state, {"bid": 0, "ask": 0, "last": 0}, 7200))
        empty_state = cloud.TickState(config=config)
        self.assertIsNone(cloud.build_tick_row(empty_state))

    def test_tick_scartato_se_incoerente_col_book(self):
        config = cloud.SymbolConfig(
            symbol="EURUSD", broker_symbol="EURUSD", symbol_id=1, digits=5, contract_size=100000.0
        )
        state = cloud.BookState(config=config, has_snapshot=True)
        state.bids = {106790: 1.0}
        state.asks = {106792: 1.0}
        self.assertAlmostEqual(cloud.book_mid_price(state), 1.06791, places=5)
        self.assertTrue(
            cloud.tick_prices_plausible(state, {"bid": 1.0679, "ask": 1.06795, "last": 0})
        )
        # Prezzo diviso erroneamente per 1e5 (scala sbagliata) -> scartato.
        self.assertFalse(
            cloud.tick_prices_plausible(state, {"bid": 0.000010679, "ask": 0.0000106795})
        )
        # Book non ancora pronto -> nessun tick pubblicato.
        empty = cloud.BookState(config=config)
        self.assertFalse(cloud.tick_prices_plausible(empty, {"bid": 1.0679, "ask": 1.06795}))

    def test_publish_tick_rows_chiama_rpc_e_gestisce_errore(self):
        with mock.patch.object(
            cloud, "_http_json", return_value={"ok": True, "count": 2}
        ) as http:
            count = cloud.publish_tick_rows(
                "https://x.supabase.co",
                "anon",
                "token",
                [{"symbol": "EURUSD"}, {"symbol": "XAUUSD"}],
            )
        self.assertEqual(count, 2)
        args = http.call_args[0]
        self.assertEqual(args[0], "POST")
        self.assertTrue(args[1].endswith("/rest/v1/rpc/market_tick_ingest"))
        self.assertEqual(args[3]["p_token"], "token")
        self.assertEqual(len(args[3]["p_ticks"]), 2)
        with mock.patch.object(cloud, "_http_json", return_value={"ok": False}):
            with self.assertRaises(RuntimeError):
                cloud.publish_tick_rows(
                    "https://x.supabase.co", "anon", "token", [{"symbol": "EURUSD"}]
                )

    def test_build_cloud_mt5_payload_da_account_web_terminal(self):
        payload = cloud.build_cloud_mt5_payload(
            5060637999,
            {
                "balance": 100000.0,
                "equity": 100025.5,
                "currency": "USD",
                "leverage": 100,
                "account_name": "Demo Polaris",
                "server_name": "MetaQuotes-Demo",
                "company": "MetaQuotes Ltd.",
                "server_build": 6416,
            },
            [
                {
                    "position_id": 42,
                    "trade_symbol": "EURUSD",
                    "trade_action": 0,
                    "trade_volume": 10_000_000,
                    "price_open": 1.07,
                    "price_close": 1.071,
                    "sl": 1.06,
                    "tp": 0,
                    "profit": 25.5,
                    "storage": 0,
                    "time_create": int(datetime(2026, 12, 28, 12, 0, tzinfo=timezone.utc).timestamp()),
                    "comment": "demo",
                }
            ],
            [],
            7200,
            now=datetime(2026, 12, 28, 12, 0, tzinfo=timezone.utc),
        )
        self.assertEqual(payload["account_login"], 5060637999)
        self.assertEqual(payload["account_name"], "Demo Polaris")
        self.assertEqual(payload["server"], "MetaQuotes-Demo")
        self.assertEqual(payload["currency"], "USD")
        self.assertEqual(payload["balance"], 100000.0)
        self.assertEqual(payload["equity"], 100025.5)
        self.assertEqual(payload["leverage"], 100)
        self.assertEqual(payload["source"], "mt5-cloud")
        self.assertEqual(payload["captured_at"], "2026-12-28T12:00:00Z")
        self.assertEqual(len(payload["positions"]), 1)
        self.assertEqual(payload["positions"][0]["symbol"], "EURUSD")
        self.assertEqual(payload["positions"][0]["side"], "buy")
        self.assertAlmostEqual(payload["positions"][0]["volume"], 0.1, places=4)
        self.assertEqual(payload["positions"][0]["time"], "2026-12-28T10:00:00Z")
        self.assertEqual(payload["risk_snapshot"]["initial_balance"], 10000.0)
        self.assertEqual(payload["risk_snapshot"]["daily_loss"], 0.0)
        self.assertEqual(payload["risk_snapshot"]["total_loss"], 0.0)
        self.assertEqual(payload["pnl_today"]["open_positions"], 1)
        self.assertFalse(payload["terminal"]["trade_allowed"])

    def test_publish_mt5_snapshot_chiama_rpc_e_gestisce_errore(self):
        with mock.patch.object(cloud, "_http_json", return_value={"ok": True, "id": 7}) as http:
            snapshot_id = cloud.publish_mt5_snapshot(
                "https://x.supabase.co",
                "anon",
                "token",
                {"account_login": 1, "balance": 100.0},
            )
        self.assertEqual(snapshot_id, 7)
        args = http.call_args[0]
        self.assertEqual(args[0], "POST")
        self.assertTrue(args[1].endswith("/rest/v1/rpc/aegis_mt5_ingest"))
        self.assertEqual(args[3]["p_token"], "token")
        self.assertEqual(args[3]["p_payload"]["account_login"], 1)
        with mock.patch.object(cloud, "_http_json", return_value={"ok": False}):
            with self.assertRaises(RuntimeError):
                cloud.publish_mt5_snapshot("https://x.supabase.co", "anon", "token", {})

    def test_filtro_volumi_pubblica_solo_barre_modificate(self):
        published = {}
        row_open = {
            "symbol": "EURUSD",
            "timeframe": "M1",
            "time_utc": "2026-12-23T11:12:00Z",
            "tick_volume": 40,
            "real_volume": 0,
        }
        row_closed = {
            "symbol": "EURUSD",
            "timeframe": "M1",
            "time_utc": "2026-12-23T11:11:00Z",
            "tick_volume": 12,
            "real_volume": 0,
        }
        first = cloud.filter_changed_volume_rows([row_closed, row_open], published)
        self.assertEqual(len(first), 2)
        cloud.remember_volume_rows(published, first)
        # Nessun cambiamento: zero righe da pubblicare.
        self.assertEqual(
            cloud.filter_changed_volume_rows(
                [dict(row_closed), dict(row_open)], published
            ),
            [],
        )
        # Solo la barra in formazione cambia; deduplica anche duplicati nel batch.
        updated_open = dict(row_open, tick_volume=41)
        changed = cloud.filter_changed_volume_rows(
            [dict(row_closed), updated_open, dict(updated_open)], published
        )
        self.assertEqual(len(changed), 1)
        self.assertEqual(volume_of(changed[0]), 41)
        cloud.remember_volume_rows(published, changed)
        self.assertEqual(published[("EURUSD", "M1", "2026-12-23T11:12:00Z")], (41, 0))

    def test_remember_volume_rows_limita_le_chiavi(self):
        published = {}
        rows = [
            {
                "symbol": "EURUSD",
                "timeframe": "M1",
                "time_utc": f"2026-12-23T11:{index:02d}:00Z",
                "tick_volume": index,
                "real_volume": 0,
            }
            for index in range(4)
        ]
        cloud.remember_volume_rows(published, rows, max_keys=2)
        self.assertEqual(len(published), 2)
        self.assertNotIn(("EURUSD", "M1", "2026-12-23T11:00:00Z"), published)
        self.assertIn(("EURUSD", "M1", "2026-12-23T11:03:00Z"), published)


def volume_of(row):
    return int(row["tick_volume"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
