import time
import unittest
from unittest.mock import Mock, patch

import app as blessing_app


class UsdmFuturesScannerTests(unittest.TestCase):
    def setUp(self):
        blessing_app.NIWAT_FUTURES_SCAN_CACHE.update({"at": 0.0, "payload": None})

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
        class FakeSession:
            def __init__(self):
                self.headers = {}
            def get(self, url, params=None, timeout=None):
                if url.endswith("/exchangeInfo"):
                    return FakeResponse(exchange)
                if url.endswith("/ticker/24hr"):
                    return FakeResponse(ticker)
                if url.endswith("/ticker/bookTicker"):
                    return FakeResponse(books)
                if url.endswith("/klines"):
                    self.last_kline_symbol = params["symbol"]
                    return FakeResponse(bars)
                raise AssertionError("Unexpected endpoint: " + url)
        fake_session = FakeSession()
        with patch.object(blessing_app.requests, "Session", return_value=fake_session):
            result = blessing_app._niwat_usdm_futures_scanner(refresh=1)
        self.assertEqual(result["provider"], "Binance USD-M Futures")
        self.assertEqual(result["market"], "USD_M_PERPETUAL")
        self.assertEqual([x["symbol"] for x in result["candidates"]], ["BTCUSDT"])
        self.assertEqual(result["candidates"][0]["source"], "Binance USD-M Futures")
        self.assertEqual(result["candidates"][0]["quantityStep"], 0.001)
        self.assertGreater(result["evaluated"], 0)

    def test_api_failure_fails_closed_without_candidates(self):
        class FailedSession:
            def __init__(self):
                self.headers = {}
            def get(self, *args, **kwargs):
                raise TimeoutError("simulated timeout")
        with patch.object(blessing_app.requests, "Session", return_value=FailedSession()):
            result = blessing_app._niwat_usdm_futures_scanner(refresh=1)
        self.assertEqual(result["status"], "source_error")
        self.assertEqual(result["provider"], "Binance USD-M Futures")
        self.assertEqual(result["candidates"], [])
        self.assertEqual(result["evaluated"], 0)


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


if __name__ == "__main__":
    unittest.main()
