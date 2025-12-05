import finnhub
import logging

class NewsFetcher:
    """
    Fetches global market indices from Finnhub and determines trend direction
    based on their percentage movement.
    """

    def __init__(self, api_key=None):
        import os
        self.api_key = api_key or os.getenv("FINNHUB_API_KEY")
        if not self.api_key:
            raise ValueError("Finnhub API key not provided. Set FINNHUB_API_KEY in env or pass it.")

        self.index_symbols = {
            "DOW": "^DJI",
            "NASDAQ": "^IXIC",
            "SP500": "^GSPC",
            "NIKKEI": "^N225",
            "HANGSENG": "^HSI",
            "FTSE": "^FTSE",
            "DAX": "^GDAXI",
        }
        self.client = finnhub.Client(api_key=self.api_key)
    
    def _get_index_change(self, symbol):
        try:
            data = self.client.quote(symbol)
            current = data.get("c")
            prev_close = data.get("pc")

            if not current or not prev_close:
                return None

            change_pct = ((current - prev_close) / prev_close) * 100
            return round(change_pct, 2)
        except Exception as e:
            logging.error(f"Finnhub error fetching {symbol}: {e}")
            return None

            change_pct = ((current - prev_close) / prev_close) * 100
            return round(change_pct, 2)

        except Exception as e:
            logging.error(f"Error fetching Finnhub index {symbol}: {e}")
            return None

    def fetch_global(self):
        """
        Fetch global indices via Finnhub and classify trend direction.
        """
        result = {}

        for name, symbol in self.index_symbols.items():
            change = self._get_index_change(symbol)
            if change is None:
                result[name] = {"change": None, "signal": "UNKNOWN"}
                continue

            if change > 0.20:
                signal = "UPTREND"
            elif change < -0.20:
                signal = "DOWNTREND"
            else:
                signal = "NEUTRAL"

            result[name] = {"change": change, "signal": signal}

        return result
