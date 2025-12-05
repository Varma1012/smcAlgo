import numpy as np
from scipy.stats import norm
import math
from connection import SessionManager,get_ltp
from datetime import datetime, timedelta


def calculate_greeks(spot, strike, days, rate, iv, option_type):
    T = days / 365
    sigma = iv / 100
    r = rate / 100
    
    if strike <= 0 or T <= 0 or sigma <= 0:
        return {"delta": 0, "gamma": 0, "theta": 0, "vega": 0, "rho": 0}

    d1 = (np.log(spot / strike) + (r + 0.5 * sigma**2) * T) / (sigma * np.sqrt(T))
    d2 = d1 - sigma * np.sqrt(T)

    if option_type == "call":
        delta = norm.cdf(d1)
    else:
        delta = -norm.cdf(-d1)

    gamma = norm.pdf(d1) / (spot * sigma * np.sqrt(T))
    vega = spot * norm.pdf(d1) * np.sqrt(T) / 100
    theta = (-spot * norm.pdf(d1) * sigma / (2 * np.sqrt(T)) 
             - r * strike * math.exp(-r*T) * norm.cdf(d2 if option_type=="call" else -d2)) / 365

    return {
        "delta": round(delta, 4),
        "gamma": round(gamma, 4),
        "theta": round(theta, 4),
        "vega": round(vega, 4),
    }


def get_next_two_expiries():
    """
    Returns current weekly expiry (nearest Thursday)
    and next weekly expiry (following Thursday)
    formatted for Breeze API.
    """
    today = datetime.utcnow()

    # Thursday = weekday 3
    this_expiry_days = (1 - today.weekday()) % 7
    if this_expiry_days == 0:
        this_expiry = today   # today is expiry day
    else:
        this_expiry = today + timedelta(days=this_expiry_days)

    next_expiry = this_expiry + timedelta(days=7)

    # Breeze API must have T06:00:00.000Z time suffix
    fmt = "%Y-%m-%dT06:00:00.000Z"
    return this_expiry.strftime(fmt), next_expiry.strftime(fmt)


def fetch_option_chain(symbol, session_mgr):
    breeze = session_mgr
    full_chain = []

    exp1, exp2 = get_next_two_expiries()

    for expiry in [exp1, exp2]:
        try:
            chain = session_mgr.get_option_chain(symbol, expiry)


            if not chain:
                print(f"No data returned for expiry {expiry}")
                continue

            for row in chain:
                try:
                    spot = float(row.get("underlying_value", 0))
                    strike = float(row.get("strike_price", 0))
                    days_to_expiry = float(row.get("days_to_expiry", 1))
                    iv = float(row.get("volatility", 0))
                    right = row.get("right", "").lower()  # Breeze gives `right=call/put`

                    greeks = calculate_greeks(
                        spot=spot,
                        strike=strike,
                        days=days_to_expiry,
                        rate=10,         # change later
                        iv=iv,
                        option_type=right
                    )

                    row.update(greeks)

                except Exception as calc_err:
                    print(f"Greek error strike {row.get('strike_price')}: {calc_err}")

            full_chain.extend(chain)

        except Exception as e:
            print(f"Fetch failed expiry {expiry}: {e}")

    return full_chain if full_chain else None

def get_atm_option(chain, right=None, spot=None):
    """
    Picks the ATM option from the chain using the given spot (or NIFTY LTP if not provided).
    right: "CE", "PE", "call", "put" or None (both allowed)
    """
    if not chain:
        return None

    # Use provided spot or fetch latest LTP
    if spot is None:
        try:
            spot = get_ltp("NIFTY")
            print("✔ Using live NIFTY LTP as spot:", spot)
        except Exception as e:
            print("❌ Could not fetch live LTP:", e)
            return None

    options = []
    for opt in chain:
        # Apply CE/PE filter if specified
        if right:
            r = (opt.get("right") or opt.get("option_type") or "").lower()
            rr = right.lower()
            if not (rr in r or rr[0] == r[:1]):  # CE/C or PE/P
                continue

        try:
            strike = float(opt.get("strike_price") or opt.get("strike") or 0)
        except Exception as e:
            print("❌ Strike parse error:", e)
            continue

        opt["strike"] = strike
        opt["atm_distance"] = abs(strike - spot)
        options.append(opt)

    if not options:
        print("❌ ERROR: No option matched filter")
        return None

    # sort by closest to spot
    options.sort(key=lambda x: x["atm_distance"])
    best = options[0]
    print("🎯 Selected ATM Option → Strike:", best["strike"], "Right:", best.get("right"))

    return best


def greek_filter(symbol, right=None, session_mgr=None):
    """
    symbol: 'NIFTY'
    right: 'call', 'put', 'CE', 'PE' or None
    session_mgr: Breeze SessionManager instance
    """

    print("➡️ Running greek_filter()")

    if session_mgr is None:
        print("❌ ERROR: session_mgr missing")
        return None

    # Fetch option chain
    print("📌 Fetching chain for", symbol)
    chain = fetch_option_chain(symbol, session_mgr)

    if not chain:
        print("❌ ERROR: fetch_option_chain returned no data")
        return None

    print(f"✔ Chain received: {len(chain)} strikes")

    # Fetch live NIFTY LTP
    try:
        spot = get_ltp(symbol)
        print("✔ Live NIFTY LTP =", spot)
    except Exception as e:
        print("❌ Could not fetch live LTP:", e)
        return None

    # Use updated get_atm_option
    return get_atm_option(chain, right=right, spot=spot)
