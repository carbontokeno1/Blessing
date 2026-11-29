import time
import unittest
from unittest.mock import Mock, patch

import app as blessing_app


class UsdmFuturesScannerTests(unittest.TestCase):
    def setUp(self):
        blessing_app.NIWAT_FUTURES_SCAN_CACHE.update({"at": 0.0, "payload": None, "blocked_until": 0.0})

    def test_mark_rate_limit_blocks_funding_and_scanner(self):
        response = Mock(status_code=418, headers={"Retry-After": "7200"})
        error = blessing_app.requests.exceptions.HTTPError("banned", response=response)
        with patch.object(blessing_app, "NIWAT_FUTURES_MARK_STREAM_ENABLED", False), patch.object(blessing_app.requests, "get", side_effect=error) as get:
            with self.assertRaises(blessing_app.requests.exceptions.HTTPError):
                blessing_app._niwat_futures_mark_price("BTCUSDT")
            with self.assertRaisesRegex(RuntimeError, "BINANCE_USDM_IP_COOLDOWN"):
                blessing_app._niwat_futures_public_get("https://fapi.binance.com/fapi/v1/fundingRate")
            self.assertEqual(blessing_app._niwat_usdm_futures_scanner(refresh=1)["status"], "source_cooldown")
            get.assert_called_once()

    def test_stream_stale_never_falls_back_to_rest(self):
        with patch.object(blessing_app, "NIWAT_FUTURES_MARK_STREAM_ENABLED", True), patch.object(blessing_app, "NIWAT_FUTURES_MARK_CACHE", {"BTCUSDT": (60000, time.time()-60)}), patch.object(blessing_app.requests, "get") as get:
            with self.assertRaisesRegex(RuntimeError, "STALE_FUTURES_MARK_STREAM"):
                blessing_app._niwat_futures_mark_price("BTCUSDT")
            get.assert_not_called()

    def test_stream_fresh_price_and_cooldown(self):
        with patch.object(blessing_app, "NIWAT_FUTURES_MARK_STREAM_ENABLED", True), patch.object(blessing_app, "NIWAT_FUTURES_MARK_CACHE", {"BTCUSDT": (60000, time.time()-1)}), patch.object(blessing_app.requests, "get") as get:
            self.assertEqual(blessing_app._niwat_futures_mark_price("BTCUSDT"), 60000)
            blessing_app.NIWAT_FUTURES_SCAN_CACHE["blocked_until"] = time.time()+120
            with self.assertRaisesRegex(RuntimeError, "STALE_FUTURES_MARK_STREAM"):
                blessing_app._niwat_futures_mark_price("BTCUSDT")
            get.assert_not_called()

    def test_paper_cycle_marks_existing_position_without_opening_when_paused(self):
        portfolio = {"id":"test", "enabled":False}
        position = {"id":"pos", "symbol":"BTCUSDT", "side":"long", "quantity":0.01}
        with patch.object(blessing_app, "SUPABASE_URL", "https://example.invalid"), patch.object(blessing_app, "SUPABASE_SERVICE_ROLE_KEY", "test"), patch.object(blessing_app, "_sb_rest", side_effect=[[portfolio],[position]]), patch.object(blessing_app, "_niwat_futures_settle_position_funding", return_value=1), patch.object(blessing_app, "_niwat_futures_mark_price", return_value=60000), patch.object(blessing_app, "_sb_rpc") as rpc, patch.object(blessing_app, "_niwat_usdm_futures_scanner") as scan:
            blessing_app._niwat_futures_paper_cycle()
            scan.assert_not_called()
            rpc.assert_called_once_with("blessing_futures_paper_mark", {"p_user_id":blessing_app.NIWAT_FUTURES_USER_ID,"p_position_id":"pos","p_price":60000})
            self.assertEqual(blessing_app.NIWAT_FUTURES_STATE["positionsChecked"], 1)

    def test_paper_cycle_stale_feed_never_opens_order(self):
        with patch.object(blessing_app, "SUPABASE_URL", "https://example.invalid"), patch.object(blessing_app, "SUPABASE_SERVICE_ROLE_KEY", "test"), patch.object(blessing_app, "_sb_rest", side_effect=[[{"id":"test","enabled":True}],[]]), patch.object(blessing_app, "_niwat_usdm_futures_scanner", return_value={"status":"source_cooldown"}), patch.object(blessing_app, "_sb_rpc") as rpc:
            blessing_app._niwat_futures_paper_cycle()
            rpc.assert_not_called()
            self.assertEqual(blessing_app.NIWAT_FUTURES_STATE["status"], "stale")
            self.assertEqual(blessing_app.NIWAT_FUTURES_STATE["entriesOpened"], 0)

    def _fixture(self):
        now_ms = int(time.time() * 1000)
        exchange = {"symbols": [{
            "symbol": "BTCUSDT", "status": "TRADING", "contractType": "PERPETUAL",
            "quoteAsset": "USDT", "filters": [
                {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                {"filterType": "PRICE_FILTER", "tickSize": "0.10"},
                {"filterType": "MIN_NOTIONAL", "notional": "5"}
            ]
        }, {
            "symbol": "ETHUSDT", "status": "BREAK", "contractType": "PERPETUAL",
            "quoteAsset": "USDT", "filters": [
                {"filterType": "LOT_SIZE", "stepSize": "0.01", "minQty": "0.01"},
                {"filterType": "PRICE_FILTER", "tickSize": "0.01"}
            ]
        }]}
        ticker = [{
            "symbol": "BTCUSDT", "lastPrice": "60000", "openPrice": "59000",
            "quoteVolume": "25000000", "closeTime": now_ms
        }, {
            "symbol": "ETHUSDT", "lastPrice": "3000", "openPrice": "2900",
            "quoteVolume": "50000000", "closeTime": now_ms
        }]
        books = [{"symbol": "BTCUSDT", "bidPrice": "59999", "askPrice": "60001"}]
        bars = []
        for i in range(65):
            close = 59000 + i * 15
            bars.append([
                now_ms - (65 - i) * 60_000, str(close - 5), str(close + 10),
                str(close - 10), str(close), "10",
                now_ms - (65 - i) * 60_000 + 59_000, "100000"
            ])
        return exchange, ticker, books, bars

    def test_scans_only_active_usdt_perpetuals_from_usdm_endpoints(self):
        exchange, ticker, books, bars = self._fixture()
        class FakeResponse:
            def __init__(self, payload):
                self.payload = payload
            def raise_for_status(self):
                return None
            def json(self):
                return self.payload
        def fake_get(url, params=None, headers=None, timeout=None):
            if url.endswith("/exchangeInfo"):
                return FakeResponse(exchange)
            if url.endswith("/ticker/24hr"):
                return FakeResponse(ticker)
            if url.endswith("/ticker/bookTicker"):
                return FakeResponse(books)
            if url.endswith("/klines"):
                return FakeResponse(bars)
            raise AssertionError("Unexpected endpoint: " + url)
        with patch.object(blessing_app.requests, "get", side_effect=fake_get):
            result = blessing_app._niwat_usdm_futures_scanner(refresh=1)
        self.assertEqual(result["provider"], "Binance USD-M Futures")
        self.assertEqual(result["market"], "USD_M_PERPETUAL")
        self.assertEqual([x["symbol"] for x in result["candidates"]], ["BTCUSDT"])
        self.assertEqual(result["candidates"][0]["source"], "Binance USD-M Futures")
        self.assertEqual(result["candidates"][0]["quantityStep"], 0.001)
        self.assertGreater(result["evaluated"], 0)

    def test_418_sets_cooldown_and_prevents_repeated_requests(self):
        response = Mock(status_code=418)
        error = blessing_app.requests.exceptions.HTTPError("418 banned", response=response)
        with patch.object(blessing_app.requests, "get", side_effect=error) as get_mock:
            first = blessing_app._niwat_usdm_futures_scanner(refresh=1)
            self.assertEqual(first["status"], "source_cooldown")
            self.assertEqual(first["error"], "BINANCE_USDM_IP_COOLDOWN")
            self.assertEqual(first["candidateCount"], 0)
            # Bypass the 20-second response cache to prove the IP circuit breaker
            # itself prevents another network request.
            blessing_app.NIWAT_FUTURES_SCAN_CACHE["at"] = 0.0
            second = blessing_app._niwat_usdm_futures_scanner(refresh=1)
            self.assertEqual(second["status"], "source_cooldown")
            self.assertGreater(second["retryAfterSeconds"], 0)
            get_mock.assert_called_once()

    def test_429_sets_short_cooldown(self):
        response = Mock(status_code=429)
        error = blessing_app.requests.exceptions.HTTPError("429 rate limited", response=response)
        with patch.object(blessing_app.requests, "get", side_effect=error) as get_mock:
            result = blessing_app._niwat_usdm_futures_scanner(refresh=1)
            self.assertEqual(result["status"], "source_cooldown")
            self.assertEqual(result["retryAfterSeconds"], 120)
            self.assertEqual(result["error"], "BINANCE_USDM_IP_COOLDOWN")
            get_mock.assert_called_once()

    def test_418_honors_retry_after_header(self):
        response = Mock(status_code=418, headers={"Retry-After": "7200"})
        error = blessing_app.requests.exceptions.HTTPError("418 banned", response=response)
        with patch.object(blessing_app.requests, "get", side_effect=error):
            result = blessing_app._niwat_usdm_futures_scanner(refresh=1)
        self.assertEqual(result["status"], "source_cooldown")
        self.assertEqual(result["retryAfterSeconds"], 7200)

    def test_disabled_portfolio_does_not_call_futures_scanner(self):
        portfolio = {
            "id": "portfolio-id", "enabled": False, "initial_capital": 1500,
            "wallet_balance": 1500, "available_margin": 1500,
            "leverage": 1, "risk_per_trade_pct": 0.5,
            "max_daily_loss_pct": 2, "max_open_positions": 3
        }
        def fake_sb_rest(table, params=None, method="GET", body=None):
            if table == "blessing_futures_paper_portfolios":
                return [portfolio]
            if table == "blessing_futures_paper_positions":
                return []
            raise AssertionError("Unexpected table: " + table)
        with patch.object(blessing_app, "SUPABASE_URL", "https://supabase.example"), \
             patch.object(blessing_app, "SUPABASE_SERVICE_ROLE_KEY", "test-service-key"), \
             patch.object(blessing_app, "_sb_rest", side_effect=fake_sb_rest), \
             patch.object(blessing_app, "_niwat_usdm_futures_scanner") as scan_mock:
            blessing_app._niwat_futures_paper_cycle()
        scan_mock.assert_not_called()
        self.assertEqual(blessing_app.NIWAT_FUTURES_STATE["status"], "paused")
        self.assertEqual(blessing_app.NIWAT_FUTURES_STATE["entryBlockReason"], "PORTFOLIO_DISABLED")

    def test_api_failure_fails_closed_without_candidates(self):
        def failed_get(*args, **kwargs):
            raise TimeoutError("simulated timeout")
        with patch.object(blessing_app.requests, "get", side_effect=failed_get):
            result = blessing_app._niwat_usdm_futures_scanner(refresh=1)
        self.assertEqual(result["status"], "source_error")
        self.assertEqual(result["provider"], "Binance USD-M Futures")
        self.assertEqual(result["candidates"], [])
        self.assertEqual(result["evaluated"], 0)



    def test_position_sizing_keeps_300_usdt_reserve_and_respects_step(self):
        qty = blessing_app._niwat_futures_size_quantity(
            price=100, stop_price=99, risk_budget=7.5,
            available_margin=1500, initial_capital=1500,
            quantity_step=0.25, min_quantity=0.25, min_notional=5
        )
        self.assertGreater(qty, 0)
        self.assertAlmostEqual(qty / 0.25, round(qty / 0.25))
        self.assertLessEqual(qty * 100 * 1.0005, 1200.000001)
        self.assertLessEqual((100 - 99) * qty, 7.5)

    def test_position_sizing_never_spends_the_initial_reserve(self):
        qty = blessing_app._niwat_futures_size_quantity(
            price=100, stop_price=99, risk_budget=7.5,
            available_margin=500, initial_capital=1500,
            quantity_step=0.01, min_quantity=0.01, min_notional=5
        )
        self.assertGreater(qty, 0)
        self.assertLessEqual(qty * 100 * 1.0005, 200.000001)
        qty_at_reserve = blessing_app._niwat_futures_size_quantity(
            price=100, stop_price=99, risk_budget=7.5,
            available_margin=300, initial_capital=1500,
            quantity_step=0.01, min_quantity=0.01, min_notional=5
        )
        self.assertEqual(qty_at_reserve, 0.0)

    def test_selective_pullback_v2_accepts_only_confirmed_bullish_futures_setup(self):
        row = {
            "symbol":"BTCUSDT","exchangeSymbol":"BTCUSDT",
            "source":"Binance USD-M Futures","price":101.0,
            "quoteVolume24h":25000000,"ema20":100.8,"ema50":100.2,
            "m1":0.12,"m5":0.70,"m15":1.20,"m60":1.1,
            "rsi14":55,"rvol":1.7,"spreadPct":0.06,
            "atrStopPct":1.0,"candleAgeSeconds":12,"candleCount":65,
            "btcMarketBias":"bullish","pullbackReclaim":True,"breakoutRetest":False
        }
        result=blessing_app._niwat_futures_selective_pullback_decision(row)
        self.assertIsNotNone(result)
        self.assertEqual(result["strategy"],"SELECTIVE_TREND_PULLBACK_V2")
        self.assertEqual(result["side"],"long")
        self.assertEqual(result["liveEntryScore"],0)

    def test_selective_pullback_v2_rejects_weak_market_or_bad_execution_quality(self):
        row = {
            "symbol":"ETHUSDT","exchangeSymbol":"ETHUSDT",
            "source":"Binance USD-M Futures","price":101.0,
            "quoteVolume24h":25000000,"ema20":100.8,"ema50":100.2,
            "m1":0.12,"m5":0.35,"m15":0.65,"m60":1.1,
            "rsi14":55,"rvol":1.7,"spreadPct":0.06,
            "atrStopPct":1.0,"candleAgeSeconds":12,"candleCount":65,
            "btcMarketBias":"bullish","pullbackReclaim":True,"breakoutRetest":False
        }
        for field,value in (("btcMarketBias","bearish"),("spreadPct",0.20),
                            ("rsi14",72),("candleAgeSeconds",100),
                            ("source","Binance TH Spot API")):
            test_row=dict(row); test_row[field]=value
            self.assertIsNone(blessing_app._niwat_futures_selective_pullback_decision(test_row),field)

    def test_selective_pullback_v2_rejects_missing_confirmation(self):
        row = {
            "symbol":"BTCUSDT","exchangeSymbol":"BTCUSDT",
            "source":"Binance USD-M Futures","price":101.0,
            "quoteVolume24h":25000000,"ema20":100.8,"ema50":100.2,
            "m1":0.12,"m5":0.35,"m15":0.65,"m60":1.1,
            "rsi14":55,"rvol":1.7,"spreadPct":0.06,
            "atrStopPct":1.0,"candleAgeSeconds":12,"candleCount":65,
            "btcMarketBias":"bullish","pullbackReclaim":False,"breakoutRetest":False
        }
        self.assertIsNone(blessing_app._niwat_futures_selective_pullback_decision(row))

    def test_futures_fast_momentum_accepts_only_futures_feed(self):
        row = {
            "symbol":"BTCUSDT","exchangeSymbol":"BTCUSDT",
            "source":"Binance USD-M Futures","price":60000,
            "quoteVolume24h":25000000,"fastEntry":True,"breakout":True,
            "m1":0.12,"m5":0.8,"rvol":2.4,"spreadPct":0.03,
            "atrStopPct":1.1,"candleAgeSeconds":12,"score":85,
            "btcMarketBias":"bullish"
        }
        result=blessing_app._niwat_usdm_fast_momentum_decision(row)
        self.assertIsNotNone(result)
        self.assertEqual(result["strategy"],"FAST_MOMENTUM")
        self.assertEqual(result["side"],"long")
        row["source"]="Binance TH Spot API"
        self.assertIsNone(blessing_app._niwat_usdm_fast_momentum_decision(row))

    def test_futures_fast_momentum_rejects_stale_or_bearish_inputs(self):
        row = {
            "symbol":"ETHUSDT","exchangeSymbol":"ETHUSDT",
            "source":"Binance USD-M Futures","price":3000,
            "quoteVolume24h":20000000,"fastEntry":True,"breakout":True,
            "m1":0.2,"m5":0.9,"rvol":2.1,"spreadPct":0.04,
            "atrStopPct":1.0,"candleAgeSeconds":120,"score":90,
            "btcMarketBias":"bullish"
        }
        self.assertIsNone(blessing_app._niwat_usdm_fast_momentum_decision(row))
        row["candleAgeSeconds"]=10
        row["btcMarketBias"]="bearish"
        self.assertIsNone(blessing_app._niwat_usdm_fast_momentum_decision(row))

    def test_position_sizing_includes_entry_and_stop_exit_fees_in_risk_budget(self):
        qty = blessing_app._niwat_futures_size_quantity(
            price=100, stop_price=99, risk_budget=7.5,
            available_margin=1500, initial_capital=1500,
            quantity_step=0.01, min_quantity=0.01, min_notional=5
        )
        planned_loss = ((100 - 99) + (100 + 99) * 0.0005) * qty
        self.assertGreater(qty, 0)
        self.assertLessEqual(planned_loss, 7.5)


if __name__ == "__main__":
    unittest.main()
