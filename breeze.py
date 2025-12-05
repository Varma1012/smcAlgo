# breeze.py  (Broker Wrapper)

import os
import logging
from dotenv import load_dotenv
from breeze_connect import BreezeConnect

logger = logging.getLogger("BreezeBroker")


class BreezeBroker:
    """
    Breeze API wrapper providing a standard method interface
    for the algo regardless of broker.
    """

    def __init__(self):
        load_dotenv()
        self.api_key = os.getenv("BREEZE_API_KEY")
        self.api_secret = os.getenv("BREEZE_SECRET_KEY")
        self.session_key = os.getenv("SESSION_KEY")
        self.connection = None

    # ---------------------------------------------------
    # LOGIN / SESSION
    # ---------------------------------------------------
    def connect(self):
        if self.connection:
            return self.connection

        if not self.session_key:
            raise Exception("❌ Missing SESSION_KEY in .env")

        breeze = BreezeConnect(api_key=self.api_key)

        try:
            breeze.generate_session(
                api_secret=self.api_secret,
                session_token=self.session_key
            )
            logger.info("✔ Breeze session authenticated")
        except Exception as e:
            logger.error(f"❌ Breeze login failed → {e}")
            raise

        self.connection = breeze
        return breeze

    # ---------------------------------------------------
    # OPTION CHAIN FETCH
    # ---------------------------------------------------
    def get_option_chain(self, symbol, expiry_iso):
        breeze = self.connect()
        full_chain = []

        try:
            # Fetch calls
            call_chain = breeze.get_option_chain_quotes(
                stock_code=symbol,
                exchange_code="NFO",
                product_type="options",
                expiry_date=expiry_iso,
                right="call",
                strike_price=""
            )
            if isinstance(call_chain, dict) and call_chain.get("Success"):
                full_chain.extend(call_chain["Success"])

            # Fetch puts
            put_chain = breeze.get_option_chain_quotes(
                stock_code=symbol,
                exchange_code="NFO",
                product_type="options",
                expiry_date=expiry_iso,
                right="put",
                strike_price=""
            )
            if isinstance(put_chain, dict) and put_chain.get("Success"):
                full_chain.extend(put_chain["Success"])

            return full_chain if full_chain else None

        except Exception as e:
            logger.error(f"❌ Error fetching option chain: {e}")
            return None

    # ---------------------------------------------------
    # LTP / FEED SUBSCRIPTIONS
    # ---------------------------------------------------
    def websocket_connect(self):
        breeze = self.connect()
        breeze.ws_connect()
        return breeze

    def subscribe_feed(self, breeze, symbol):
        breeze.subscribe_feeds(
            exchange_code="NSE",
            stock_code=symbol,
            product_type="others",
            expiry_date="",
            strike_price="0",
            right="others",
            get_exchange_quotes=True,
            get_market_depth=False
        )
