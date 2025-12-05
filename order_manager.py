# order_manager.py
import pandas as pd
import time
import threading
import logging
from typing import Optional, Dict, Any
import os
import json
from copy import deepcopy
import sqlite3

from connection import get_ltp

logger = logging.getLogger("OrderManager")
logger.setLevel(logging.INFO)


class OrderManager:
    """
    OrderManager with SQLite persistence + optional CSV backup.
    Supports paper trading and real trading via Breeze.
    """

    def __init__(self, breeze_client, session_mgr, market_data=None, trader_type="paper",
                 db_path="trades.db", csv_backup="trades.csv"):
        self.breeze = breeze_client
        self.session_mgr = session_mgr
        self.market_data = market_data
        self.trader_type = (trader_type or "paper").lower()
        self.db_path = db_path
        self.csv_backup = csv_backup

        # Paper balance example
        self.paper_balance = 500000.0

        # Columns definition
        self.columns = [
            "id", "symbol", "instrument_type", "expiry", "strike_price", "side", "qty",
            "entry_price", "entry_time", "order_value", "enter_value", "entry_brokerage",
            "net_entry_cost", "option_token", "option_entry_price", "stop_loss", "take_profit",
            "exit_price", "exit_value", "exit_time", "exit_brokerage", "mtm", "p_l",
            "remaining_balance", "status", "broker_response", "full_details"
        ]

        # Cached in-memory DataFrame
        self.trade_log = pd.DataFrame(columns=self.columns)

        # Internal bookkeeping
        self._next_id = 1
        self._monitor_thread = None
        self._monitor_running = False
        self._monitor_lock = threading.Lock()

        # Initialize database
        self._init_db()
        self._load_trades_from_db()

    # -------------------------
    # Database helpers
    # -------------------------
    def _get_conn(self):
        return sqlite3.connect(self.db_path)

    def _init_db(self):
        with self._get_conn() as conn:
            cols_sql = ", ".join([f"{col} TEXT" for col in self.columns])
            conn.execute(f"""
                CREATE TABLE IF NOT EXISTS trades (
                    {cols_sql},
                    PRIMARY KEY(id)
                )
            """)
            conn.commit()
    
    def _load_trades_from_db(self):
        with self._get_conn() as conn:
            df = pd.read_sql_query("SELECT * FROM trades ORDER BY id ASC", conn)
            if not df.empty:
                # convert numeric columns back to float
                for col in ["strike_price", "qty", "entry_price", "order_value", "enter_value",
                            "entry_brokerage", "net_entry_cost", "option_entry_price", "stop_loss",
                            "take_profit", "exit_price", "exit_value", "exit_brokerage", "mtm",
                            "p_l", "remaining_balance"]:
                    if col in df.columns:
                        df[col] = pd.to_numeric(df[col], errors="coerce")
                df["entry_time"] = pd.to_datetime(df["entry_time"], errors="coerce")
                df["exit_time"] = pd.to_datetime(df["exit_time"], errors="coerce")
                # deserialize JSON fields
                for col in ["full_details", "broker_response"]:
                    if col in df.columns:
                        df[col] = df[col].apply(lambda x: self.safe_json_load(x))
                self.trade_log = df
                if not df.empty:
                    self._next_id = int(df["id"].max()) + 1
            logger.info("Loaded %s trades from SQLite", len(self.trade_log))

    def _persist_trade(self, trade: Dict[str, Any]):
        trade_copy = trade.copy()

        # Convert complex types to JSON
        for col in ["full_details", "broker_response"]:
            if col in trade_copy and trade_copy[col] is not None:
                trade_copy[col] = json.dumps(trade_copy[col])

        # Convert Timestamps to string
        for col in ["entry_time", "exit_time"]:
            if col in trade_copy and trade_copy[col] is not None:
                if isinstance(trade_copy[col], pd.Timestamp):
                    trade_copy[col] = trade_copy[col].isoformat()

        # Convert numpy types to Python native
        import numpy as np
        for k, v in trade_copy.items():
            if isinstance(v, (np.integer, np.int64)):
                trade_copy[k] = int(v)
            elif isinstance(v, (np.floating, np.float64)):
                trade_copy[k] = float(v)
            elif v is pd.NaT:
                trade_copy[k] = None

        with self._get_conn() as conn:
            placeholders = ", ".join("?" for _ in trade_copy)
            columns = ", ".join(trade_copy.keys())
            values = list(trade_copy.values())
            try:
                conn.execute(f"INSERT OR REPLACE INTO trades ({columns}) VALUES ({placeholders})", values)
                conn.commit()
                logger.info(f"Trade persisted to DB: id={trade_copy.get('id')}")
            except Exception:
                logger.exception("Failed to persist trade to DB")

        self._save_trade_log_csv()




    def _save_trade_log_csv(self):
        try:
            with self._monitor_lock:
                df_copy = self.trade_log.copy()
            for col in df_copy.columns:
                df_copy[col] = df_copy[col].apply(
                    lambda x: json.dumps(x, default=str) if isinstance(x, (dict, list)) else ("" if pd.isna(x) else str(x))
                )
            df_copy.to_csv(self.csv_backup, index=False)
        except Exception:
            logger.exception("Failed to save trade log CSV")

    # -------------------------
    # Fetch LTP
    # -------------------------
    def _get_ltp(self, symbol: str) -> float:
        price = get_ltp(symbol)
        if price is None:
            raise RuntimeError(f"LTP not available for {symbol}")
        return float(price)

    # -------------------------
    # Option selection
    # -------------------------
    def _select_option_for_side(self, index_symbol: str, side: str) -> Optional[Dict[str, Any]]:
        try:
            from optionchain import greek_filter, fetch_option_chain
        except Exception:
            logger.exception("optionchain module import failed.")
            return None

        desired_right = "call" if str(side).upper() == "BUY" else "put"

        # Try primary ATM picker
        try:
            try:
                candidate = greek_filter(index_symbol, desired_right,session_mgr=self.session_mgr)
            except TypeError:
                candidate = greek_filter(index_symbol,session_mgr=self.session_mgr)
        except Exception as e:
            logger.debug(f"greek_filter failed: {e}", exc_info=True)
            candidate = None

        # Validate ATM pick
        if isinstance(candidate, dict):
            price = candidate.get("last_price") or candidate.get("ltp") or 0

            right_field = str(candidate.get("right") or candidate.get("option_type") or "").lower()
            # If broker returns CE/PE or CALL/PUT we validate it
            if right_field:
                if desired_right == "call" and right_field.startswith("c"):
                    if price not in (0, None):
                        return candidate
                elif desired_right == "put" and right_field.startswith("p"):
                    if price not in (0, None):
                        return candidate
            else:
                # if API does not give "right", accept
                if price not in (0, None):
                    return candidate

        # 🔥 Fallback selection using option chain — pick nearest ATM
        try:
            chain = fetch_option_chain(index_symbol, self.session_mgr)
        except Exception as e:
            logger.exception("fallback fetch_option_chain failed: %s", e)
            return None

        if not chain:
            logger.info(f"Option chain empty for {index_symbol}")
            return None

        # Determine spot from chain safely
        spot = None
        for opt in chain:
            for key in ["underlying_price", "spot", "underlying", "index_price", "ltp"]:
                if key in opt and opt[key]:
                    try:
                        spot = float(opt[key])
                        break
                    except:
                        pass
            if spot:
                break

        if not spot:
            return None

        desired_keys = ("call", "ce", "c") if desired_right == "call" else ("put", "pe", "p")

        candidates = []
        for opt in chain:
            opt_right = str(opt.get("right") or opt.get("option_type") or "").lower()
            if not any(opt_right.startswith(k) for k in desired_keys):
                continue

            price = opt.get("last_price") or opt.get("ltp") or 0
            if price in (0, None):
                continue

            try:
                strike = float(opt.get("strike_price") or opt.get("strike") or 0)
            except:
                continue

            opt["strike"] = strike
            opt["atm_distance"] = abs(strike - spot)
            candidates.append(opt)

        if not candidates:
            return None

        # Sort the fallback by nearest ATM
        candidates.sort(key=lambda x: x["atm_distance"])
        return candidates[0]


    # -------------------------
    # Place order
    # -------------------------
    def place_order(self, symbol: str, side: str, qty: int, entry_price: Optional[float] = None,
                    stop_loss: Optional[float] = None, take_profit: Optional[float] = None):
        side_u = str(side).upper()
        best_option = None
        option_token = None
        option_entry_price = None
        strike = None
        expiry = None

        # Option selection
        try:
            best_option = self._select_option_for_side(symbol, side_u)
            if best_option:
                best_option = deepcopy(best_option)
                strike = best_option.get("strike_price") or best_option.get("strike")
                expiry = best_option.get("expiry") or best_option.get("expiry_date")
                right = best_option.get("right", None)
                if right:
                    right = str(right).upper()
                else:
                    right = "CE" if side_u == "BUY" else "PE"
                option_token = f"{symbol}{strike}{right}"
                for k in ("last_price", "ltp", "price"):
                    if k in best_option and best_option[k] is not None:
                        option_entry_price = float(best_option[k])
                        break
        except Exception:
            logger.exception("Error during option selection/execution")

        # PAPER TRADE
        if self.trader_type == "paper":
            if entry_price is None:
                raise ValueError("Paper mode requires entry_price")
            trade_id = self._next_id
            self._next_id += 1
            option_entry_price_val = option_entry_price or entry_price
            order_value = float(qty) * float(entry_price)
            entry_brokerage = order_value * 0.0005
            net_entry_cost = order_value + entry_brokerage
            self.paper_balance -= net_entry_cost

            raw_row = {
                "id": trade_id,
                "symbol": symbol,
                "instrument_type": "CE" if option_token and "CE" in str(option_token) else ("PE" if option_token else "FUT"),
                "expiry": expiry,
                "strike_price": float(strike) if strike else None,
                "side": side_u,
                "qty": float(qty),
                "entry_price": float(entry_price),
                "entry_time": pd.Timestamp.now(),
                "order_value": round(order_value, 2),
                "enter_value": round(order_value, 2),
                "entry_brokerage": round(entry_brokerage, 2),
                "net_entry_cost": round(net_entry_cost, 2),
                "option_token": option_token,
                "option_entry_price": round(option_entry_price_val, 2),
                "stop_loss": stop_loss,
                "take_profit": take_profit,
                "exit_price": None,
                "exit_value": None,
                "exit_time": None,
                "exit_brokerage": None,
                "mtm": 0.0,
                "p_l": None,
                "remaining_balance": round(self.paper_balance, 2),
                "status": "OPEN",
                "broker_response": None,
                "full_details": best_option if isinstance(best_option, dict) else None
            }

            with self._monitor_lock:
                self.trade_log = pd.concat([self.trade_log, pd.DataFrame([raw_row], columns=self.trade_log.columns)], ignore_index=True)
                self._persist_trade(raw_row)
            return raw_row

        # REAL TRADE
        try:
            resp_under = self.breeze.place_order(
                stock_code=symbol,
                exchange_code="NSE",
                product="margin",
                order_type="market",
                price=0,
                action="buy" if side_u == "BUY" else "sell",
                quantity=qty
            )
        except Exception as e:
            logger.error("Failed placing real underlying order for %s: %s", symbol, e)
            resp_under = {"error": str(e)}

        trade_id = self._next_id
        self._next_id += 1
        raw_entry = {
            "id": trade_id,
            "symbol": symbol,
            "instrument_type": "FUT" if not option_token else ("CE" if "CE" in str(option_token) else "PE"),
            "expiry": expiry,
            "strike_price": float(strike) if strike else None,
            "side": side_u,
            "qty": float(qty),
            "entry_price": float(entry_price) if entry_price else None,
            "entry_time": pd.Timestamp.now(),
            "order_value": None,
            "enter_value": None,
            "entry_brokerage": None,
            "net_entry_cost": None,
            "option_token": option_token,
            "option_entry_price": option_entry_price,
            "stop_loss": stop_loss,
            "take_profit": take_profit,
            "exit_price": None,
            "exit_value": None,
            "exit_time": None,
            "exit_brokerage": None,
            "mtm": 0.0,
            "p_l": None,
            "remaining_balance": None,
            "status": "OPEN",
            "broker_response": resp_under,
            "full_details": best_option if isinstance(best_option, dict) else None
        }

        with self._monitor_lock:
            self.trade_log = pd.concat([self.trade_log, pd.DataFrame([raw_entry], columns=self.trade_log.columns)], ignore_index=True)
            self._persist_trade(raw_entry)

        return raw_entry
    
    # -------------------------
    # Close position
    # -------------------------
    @staticmethod
    def safe_json_load(x):
        if not x or not isinstance(x, str) or x.strip() == "":
            return None
        try:
            return json.loads(x)
        except Exception:
            return None

    # then apply it
    
    def _update_trade_db(self, trade_id, updates: dict):
        """
        Safe updater — updates only provided fields in DB.
        Works even if some fields missing.
        """

        if not updates:
            logger.warning("⚠ update_trade_db called with empty update dict")
            return

        try:
            conn = sqlite3.connect(self.db_path)
            cur  = conn.cursor()

            # Build dynamic SET clause
            set_clause = ", ".join([f"{col} = ?" for col in updates.keys()])
            values     = list(updates.values())
            values.append(trade_id)

            sql = f"UPDATE trades SET {set_clause} WHERE id = ?"

            logger.debug(f"🔹 SQL EXECUTE: {sql} with {values}")

            cur.execute(sql, values)
            conn.commit()

            if cur.rowcount == 0:
                logger.error(f"❌ DB update did not modify any row — Trade ID {trade_id} missing")
            else:
                logger.info(f"✔ DB rows updated = {cur.rowcount}")

            conn.close()

        except Exception:
            logger.exception("❌ Exception in _update_trade_db()")

    def trade_exists(self, t_id):
        try:
            conn = sqlite3.connect(self.db_path)
            cur = conn.cursor()
            cur.execute("SELECT 1 FROM trades WHERE id = ?", (t_id,))
            result = cur.fetchone()
            conn.close()
            return result is not None
        except Exception as e:
            print("Error checking trade:", e)
            return False
    def get_trade_row(self, t_id):
        conn = sqlite3.connect(self.db_path)
        cur = conn.cursor()
        cur.execute("SELECT * FROM trades WHERE id = ?", (t_id,))
        row = cur.fetchone()
        conn.close()
        return row

    def close_position(self, trade_ref, reason="MANUAL EXIT"):
        import numpy as np
        import pandas as pd
        logger.info("🔻 ENTER close_position() 🔻")

        try:
            logger.debug(f"➡ trade_ref received = {trade_ref}")

            # Resolve trade ID
            t_id = trade_ref.get("id") if isinstance(trade_ref, dict) else trade_ref
            t_id = int(t_id)

            logger.debug(f"➡ Resolved trade ID = {t_id}")
            logger.debug(f"➡ Checking trade existence in DB for ID = {t_id}")

            # ---- Check trade exists ----
            matches = self.trade_exists(t_id)
            if not matches:
                logger.error(f"❌ Trade ID {t_id} not found")
                return {"status": "fail", "message": f"Trade id {t_id} not found"}

            # ---- Fetch trade row ----
            row_tuple = self.get_trade_row(t_id)

            if not row_tuple:
                logger.error(f"❌ Failed to fetch row for Trade ID {t_id}")
                return {"status": "fail", "message": "Could not load trade record"}

            # ---- Convert tuple → dict ----
            columns = [
                "id", "symbol", "instrument_type", "expiry", "strike_price", "side",
                "qty", "entry_price", "entry_time", "order_value", "enter_value",
                "entry_brokerage", "net_entry_cost", "option_token", "option_entry_price",
                "stop_loss", "take_profit", "exit_price", "exit_value", "exit_time",
                "exit_brokerage", "mtm", "p_l", "remaining_balance", "status",
                "broker_response", "full_details"
            ]

            row = dict(zip(columns, row_tuple))
            logger.debug(f"➡ Trade row loaded: {row}")

        except Exception as e:
            logger.exception("❌ close_position failed resolving trade reference")
            return {"status": "fail", "message": "Trade lookup error"}

        # ---- Extract required values safely ----
        symbol = row.get("symbol")
        side = str(row.get("side")).upper()

        # Handle numeric conversion safely
        qty = float(row.get("qty", 0) or 0)

        ep = row.get("entry_price")
        entry_price = float(ep) if ep not in (None, "", "nan") else None

        entry_brokerage = float(row.get("entry_brokerage") or 0.0)

        logger.debug(f"➡ Extracted fields: symbol={symbol}, side={side}, qty={qty}, entry_price={entry_price}, brokerage={entry_brokerage}")


        logger.info(f"📌 Closing symbol={symbol} side={side} qty={qty} entry={entry_price}")

        if qty <= 0:
            logger.error("❌ invalid quantity")
            return {"status": "fail", "message": "Invalid quantity (0)"}

        # Assuming your trade row has 'option_token'
        option_symbol = row.get("option_token")  # e.g., "NIFTY26050.0CALL"

        if not option_symbol:
            logger.error("❌ Option token missing in trade data")
            exit_price = None
        else:
            try:
                exit_price = float(self._get_ltp(option_symbol))
                logger.info(f"✔ Exit price fetched for {option_symbol} = {exit_price}")
            except Exception as e:
                logger.error(f"❌ Failed to fetch LTP for {option_symbol}: {e}")
                exit_price = None


        exit_brokerage = round(qty * exit_price * 0.0005, 2)

        # ============================================
        # PAPER MODE
        # ============================================
        if self.trader_type == "paper":
            logger.info("📌 PAPER MODE EXIT START")

            entry_value = qty * entry_price
            exit_value  = qty * exit_price
            pnl         = round((exit_value - exit_brokerage) - (entry_value + entry_brokerage), 2)

            logger.info(f"💰 Paper exit value={exit_value} pnl={pnl}")

            self.paper_balance += (exit_value - exit_brokerage)

            # ---------------------------------------------------
            # 1) Locate in-memory log
            # ---------------------------------------------------
            matches = self.trade_log.index[self.trade_log["id"] == t_id].tolist()
            idx = matches[0] if matches else None

            if idx is None:
                logger.warning(f"⚠ Trade ID {t_id} not found in memory — updating DB only")

                # Update DB directly
                try:
                    self._update_trade_db(
                        t_id,
                        {
                            "exit_price":  round(exit_price, 2),
                            "exit_time":   pd.Timestamp.now().isoformat(),
                            "exit_brokerage": exit_brokerage,
                            "p_l":         pnl,
                            "exit_value":  round(exit_value, 2),
                            "status":      "CLOSED",
                            "broker_response": reason,
                        }
                    )
                    logger.info("✔ Trade updated in DB successfully (no memory row)")
                except Exception:
                    logger.exception("❌ DB update failed for missing memory row")

                # Finish without touching trade_log DataFrame
                return {"status": "success", "message": "Closed via DB fallback"}

            # ---------------------------------------------------
            # 2) Update in-memory trade log
            # ---------------------------------------------------
            with self._monitor_lock:
                logger.debug("📝 Updating trade_log row in memory")
                update_time = pd.Timestamp.now()

                self.trade_log.at[idx, "exit_price"] = round(exit_price, 2)
                self.trade_log.at[idx, "exit_time"]  = update_time
                self.trade_log.at[idx, "exit_brokerage"] = exit_brokerage
                self.trade_log.at[idx, "p_l"] = pnl
                self.trade_log.at[idx, "exit_value"] = round(exit_value, 2)
                self.trade_log.at[idx, "remaining_balance"] = round(self.paper_balance, 2)
                self.trade_log.at[idx, "status"] = "CLOSED"
                self.trade_log.at[idx, "broker_response"] = reason

            # ---------------------------------------------------
            # 3) Persist changes to DB
            # ---------------------------------------------------
            logger.info("📌 Calling _update_trade_db() for MEMORY MODE")
            try:
                self._update_trade_db(
                    t_id,
                    {
                        "exit_price":  round(exit_price, 2),
                        "exit_time":   update_time.isoformat(),
                        "exit_brokerage": exit_brokerage,
                        "p_l":         pnl,
                        "exit_value":  round(exit_value, 2),
                        "status":      "CLOSED",
                        "broker_response": reason,
                    }
                )
                logger.info("✔ _update_trade_db SUCCESS (MEMORY MODE)")
            except Exception:
                logger.exception("❌ DATABASE UPDATE FAILED (MEMORY MODE)")



        # ============================================
        # REAL MODE
        # ============================================
        logger.info("📌 REAL MODE EXIT START")

        try:
            action = "sell" if side == "BUY" else "buy"
            logger.info(f"📤 Sending broker exit order action={action} qty={qty}")

            resp = self.breeze.place_order(
                stock_code=symbol,
                exchange_code="NSE",
                product="margin",
                order_type="market",
                price=0,
                action=action,
                quantity=qty
            )

            logger.info(f"✔ Broker response received = {resp}")

        except Exception as e:
            logger.exception("❌ Broker placing order failed")
            return {"status": "fail", "message": f"broker error: {e}"}

        entry_value = qty * entry_price if entry_price else None
        exit_value = qty * exit_price
        pnl = round((exit_value - entry_value) - (entry_brokerage + exit_brokerage), 2) if entry_value else None

        logger.info(f"💰 Real exit value={exit_value} pnl={pnl}")

        with self._monitor_lock:
            logger.debug("📝 Updating real trade_log row")
            self.trade_log.at[idx, "exit_price"] = round(exit_price, 2)
            self.trade_log.at[idx, "exit_time"] = pd.Timestamp.now()
            self.trade_log.at[idx, "status"] = "CLOSED"
            self.trade_log.at[idx, "exit_brokerage"] = exit_brokerage
            self.trade_log.at[idx, "p_l"] = pnl
            self.trade_log.at[idx, "exit_value"] = round(exit_value, 2)
            self.trade_log.at[idx, "broker_response"] = resp

        logger.info("📌 Calling _update_trade_db() REAL MODE")

        try:
            self._update_trade_db(t_id,{
                "exit_price": round(exit_price, 2),
                "exit_time": self.trade_log.at[idx, "exit_time"].isoformat(),
                "exit_brokerage": exit_brokerage,
                "p_l": pnl,
                "exit_value": round(exit_value, 2),
                "status": "CLOSED",
                "broker_response": json.dumps(resp)
            })
            logger.info("✔ _update_trade_db SUCCESS (REAL MODE)")

        except Exception as e:
            logger.exception("❌ DATABASE UPDATE FAILED (REAL MODE)")

        logger.info("🔺 EXIT close_position() 🔺")
        return {"status": "success", "message": "Trade closed", "p_l": pnl}



    # -------------------------
    # Monitor positions
    # -------------------------
    def _check_open_positions_and_close(self):
        with self._monitor_lock:
            open_trades = self.trade_log[self.trade_log["status"] == "OPEN"]
        for idx, row in open_trades.iterrows():
            sl = row.get("stop_loss")
            tp = row.get("take_profit")
            if sl is None and tp is None:
                continue
            try:
                ltp = self._get_ltp(row["symbol"])
            except Exception:
                continue
            if sl is not None and ltp <= float(sl):
                self.close_position(idx, reason="STOP LOSS HIT")
            elif tp is not None and ltp >= float(tp):
                self.close_position(idx, reason="TAKE PROFIT HIT")

    def monitor_positions(self, sleep_seconds=5):
        logger.info("Position monitor started (interval=%s sec)", sleep_seconds)
        self._monitor_running = True
        try:
            while self._monitor_running:
                try:
                    self._check_open_positions_and_close()
                except Exception:
                    logger.exception("Error inside monitor loop")
                time.sleep(sleep_seconds)
        finally:
            logger.info("Position monitor stopped")

    def start_monitor(self, sleep_seconds=5):
        if self._monitor_thread and self._monitor_thread.is_alive():
            logger.info("Monitor thread already running")
            return
        self._monitor_thread = threading.Thread(target=self.monitor_positions, args=(sleep_seconds,), daemon=True)
        self._monitor_thread.start()
        logger.info("Started monitor thread")

    def stop_monitor(self):
        self._monitor_running = False
        if self._monitor_thread:
            self._monitor_thread.join(timeout=2)
            logger.info("Stopped monitor thread")
