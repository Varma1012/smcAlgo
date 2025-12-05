# connection.py  (Unified Broker Interface)

import logging
from datetime import datetime, timedelta
import threading

logger = logging.getLogger("Connection")
logger.setLevel(logging.INFO)

# ==========================================
# Broker Loader
# ==========================================
def load_broker():
    from breeze import BreezeBroker  # swap broker here
    return BreezeBroker()  # Replace with AngelBroker(), ZerodhaBroker(), etc.

# ==========================================
# LTP Storage (thread-safe)
# ==========================================
class LTPStore:
    _lock = threading.Lock()
    _prices = {}

    @classmethod
    def update(cls, symbol, price):
        with cls._lock:
            cls._prices[symbol] = float(price)

    @classmethod
    def get(cls, symbol):
        with cls._lock:
            return cls._prices.get(symbol)

def get_ltp(symbol):
    price = LTPStore.get(symbol)
    if price is None:
        raise RuntimeError(f"LTP not available for {symbol}")
    return float(price)


# ==========================================
# Session Manager / Unified Broker Interface
# ==========================================
class SessionManager:
    def __init__(self):
        self._broker = load_broker()
        self._session = None

    def get_session(self):
        if not self._session:
            self._session = self._broker.connect()
        return self._session

    # --------------------------
    # Historical data
    # --------------------------
    def get_historical_data(self, symbol, interval="5minute"):
        session = self.get_session()
        from_date, to_date = self.get_from_to_dates(interval)
        return self._broker.get_historical_data(
            interval=interval,
            stock_code=symbol,
            exchange_code="NSE",
            from_date=from_date,
            to_date=to_date
        )

    def get_from_to_dates(self, interval):
        # Customize if needed per broker
        to_date = datetime.now()
        if interval.endswith("minute"):
            delta_min = int(interval.replace("minute", ""))
            from_date = to_date - timedelta(days=7)  # last 7 days by default
        elif interval.endswith("hour"):
            delta_hour = int(interval.replace("hour", ""))
            from_date = to_date - timedelta(days=30)
        else:
            from_date = to_date - timedelta(days=30)
        return from_date.strftime("%Y-%m-%d"), to_date.strftime("%Y-%m-%d")

    # --------------------------
    # Place order
    # --------------------------
    def place_order(self, symbol, side, qty):
        session = self.get_session()
        side_u = str(side).upper()
        try:
            resp = self._broker.place_order(
                stock_code=symbol,
                exchange_code="NSE",
                product="margin",
                order_type="market",
                price=0,
                action="buy" if side_u == "BUY" else "sell",
                quantity=qty
            )
            return resp
        except Exception as e:
            logger.exception("Broker place_order failed: %s", e)
            return {"error": str(e)}

    # --------------------------
    # Exit order
    # --------------------------
    def exit_order(self, symbol, side, qty):
        # reverse the side
        side_u = str(side).upper()
        exit_side = "sell" if side_u == "BUY" else "buy"
        session = self.get_session()
        try:
            resp = self._broker.place_order(
                stock_code=symbol,
                exchange_code="NSE",
                product="margin",
                order_type="market",
                price=0,
                action=exit_side,
                quantity=qty
            )
            return resp
        except Exception as e:
            logger.exception("Broker exit_order failed: %s", e)
            return {"error": str(e)}

    # --------------------------
    # Option chain
    # --------------------------
    def get_option_chain(self, symbol, expiry_iso):
        session = self.get_session()
        try:
            return self._broker.get_option_chain(symbol=symbol, expiry_iso=expiry_iso)
        except Exception as e:
            logger.exception("Broker get_option_chain failed: %s", e)
            return []

# ==========================================
# WebSocket Candle Builder
# ==========================================
class WebSocketCandleBuilder:
    def __init__(self, session, symbol="NIFTY"):
        self.session = session
        self.symbol = symbol
        self.current_1m_candle = None
        self.current_5m_candle = None
        self.completed_1m = None
        self.completed_5m = None
        logger.info("WebSocket Candle Builder initialized")

    def _new_candle(self, ts, price, volume):
        return {
            "datetime": ts,
            "open": price,
            "high": price,
            "low": price,
            "close": price,
            "volume": volume
        }

    def on_tick(self, tick):
        try:
            price = float(tick.get("last"))
            volume = float(tick.get("ltq") or 0)
            ts_str = tick.get("ltt")
            ts = datetime.strptime(ts_str, "%a %b %d %H:%M:%S %Y")
        except Exception as e:
            logger.warning(f"Invalid tick → {tick} | {e}")
            return

        LTPStore.update(self.symbol, price)
        minute_key = ts.replace(second=0, microsecond=0)

        # 1-minute candle
        if not self.current_1m_candle or self.current_1m_candle["datetime"] != minute_key:
            if self.current_1m_candle:
                self.completed_1m = self.current_1m_candle.copy()
            self.current_1m_candle = self._new_candle(minute_key, price, volume)
        else:
            self.current_1m_candle["close"] = price
            self.current_1m_candle["high"] = max(self.current_1m_candle["high"], price)
            self.current_1m_candle["low"] = min(self.current_1m_candle["low"], price)
            self.current_1m_candle["volume"] += volume

        # 5-minute candle
        five_key = minute_key.replace(minute=(minute_key.minute - minute_key.minute % 5))
        if not self.current_5m_candle or self.current_5m_candle["datetime"] != five_key:
            if self.current_5m_candle:
                self.completed_5m = self.current_5m_candle.copy()
            self.current_5m_candle = self._new_candle(five_key, price, volume)
        else:
            self.current_5m_candle["close"] = price
            self.current_5m_candle["high"] = max(self.current_5m_candle["high"], price)
            self.current_5m_candle["low"] = min(self.current_5m_candle["low"], price)
            self.current_5m_candle["volume"] += volume

    def get_completed_candles(self):
        return self.completed_1m, self.completed_5m

# ==========================================
# WebSocket start helper
# ==========================================
def start_websocket(symbol="NIFTY"):
    mgr = SessionManager()
    session = mgr.get_session()
    builder = WebSocketCandleBuilder(session, symbol=symbol)

    def tick_handler(tick):
        builder.on_tick(tick)

    session.on_ticks = tick_handler
    logger.info("🌐 Connecting WebSocket...")
    session.ws_connect()
    logger.info(f"📡 Subscribing WebSocket feed: {symbol}")
    mgr._broker.subscribe_feed(session, symbol)

    return builder
