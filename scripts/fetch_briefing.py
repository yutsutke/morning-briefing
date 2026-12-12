#!/usr/bin/env python3
"""
Morning briefing data fetcher.

Runs on GitHub Actions (open network), writes data/briefing.json.
Chat then reads it via:
  https://raw.githubusercontent.com/yutsutke/<repo>/main/data/briefing.json

Data sources (all keyless except the optional FMP key):
  - Open-Meteo   : numeric daily forecast for Hachioji
  - JMA (気象庁)  : official Tokyo-area weather text
  - yfinance     : index levels + watchlist quotes + crude oil futures (Brent / WTI)
  - yfinance screener : US day gainers/losers (Yahoo predefined "day_gainers"/"day_losers")
  - FMP (optional): market gainers/losers, used instead of the screener if FMP_API_KEY is set
  - yfinance custom screener : China A-shares (Shanghai/Shenzhen) and Hong Kong gainers/losers

Design notes:
  - Fetch EVERYTHING every day. Day-of-week rules (skip Mon stock ranking,
    add weekend weather Wed/Thu/Fri) are a *presentation* concern handled in chat,
    not here. The JSON is a superset.
  - Every source is wrapped in try/except; failures are recorded in "errors"
    so the JSON always writes.
"""

import json
import os
import sys
from datetime import datetime, timezone, timedelta

import requests  # top-level: small, always available on the runner

JST = timezone(timedelta(hours=9))

# ---- Location (Hachioji) -------------------------------------------------
LAT, LON = 35.66, 139.32
LOCATION_NAME = "八王子"

# ---- Watchlist (edit freely) --------------------------------------------
INDICES = ["^GSPC", "^IXIC", "^DJI"]
SPACE = ["RDW", "LUNR", "SPCX", "VOYG", "RKLB", "ASTS"]
AI_SEMI = ["NVDA", "MU", "AVGO", "TSM"]
# Robotics: Agility Robotics (AGLT). Former SPAC CCXI; merger closed 2026-11-04, AGLT trading from 2026-11-05
ROBOTICS = ["AGLT"]
# ---- China / Hong Kong (edit freely) ------------------------------------
# Markets close 16:00 China time (17:00 JST), so the 04:50 JST run sees the
# previous session's close, the same way the US numbers do.
CN_INDICES = ["000001.SS", "399001.SZ", "000300.SS", "^HSI", "HSTECH.HK"]
CN_BIGTECH = ["0700.HK", "9988.HK", "1810.HK", "1211.HK"]
CN_AI = ["0100.HK", "2513.HK"]            # AI models: MiniMax, Zhipu (both listed 2026-01)
CN_AI_SEMI = ["688981.SS", "688256.SS"]
CN_ROBOTICS = ["9880.HK", "688836.SS", "2432.HK"]   # UBTech, Unitree (STAR, 2026-08), Dobot
# Crude oil futures. WTI uses Yahoo's continuous CL=F. Brent's continuous BZ=F
# splices the expired and new contracts on the roll (seen 2026-12-01: -3.8% shown
# vs +4.8% actual), so Brent uses the explicit front-month contract instead.
MONTH_CODES = "FGHJKMNQUVXZ"


def brent_front_ticker(today):
    """Brent contract for month M+2 expires on the last business day of month M,
    so during month M the front contract is M+2. e.g. 2026-12 -> BZG27.NYM."""
    m = today.month + 2
    y = today.year + (m - 1) // 12
    m = (m - 1) % 12 + 1
    return f"BZ{MONTH_CODES[m - 1]}{y % 100:02d}.NYM", f"{y}-{m:02d}"

NAMES = {
    "^GSPC": "S&P 500", "^IXIC": "NASDAQ総合", "^DJI": "ダウ工業株30種",
    "RDW": "Redwire", "LUNR": "Intuitive Machines", "RKLB": "Rocket Lab",
    "ASTS": "AST SpaceMobile", "SPCX": "SpaceX", "VOYG": "Voyager Technologies",
    "NVDA": "NVIDIA", "MU": "Micron",
    "AVGO": "Broadcom", "TSM": "TSMC",
    "AGLT": "Agility Robotics",
    "000001.SS": "上海総合", "399001.SZ": "深セン成分", "000300.SS": "CSI300（滬深300）",
    "^HSI": "ハンセン指数", "HSTECH.HK": "ハンセンテック指数",
    "0700.HK": "テンセント", "9988.HK": "アリババ（香港）", "1810.HK": "シャオミ",
    "1211.HK": "BYD（香港）", "688981.SS": "SMIC（中芯国際・上海）",
    "688256.SS": "カンブリコン（寒武紀）", "9880.HK": "UBTech（優必選）",
    "0100.HK": "MiniMax", "2513.HK": "智譜（Zhipu / Z.ai）",
    "688836.SS": "Unitree（宇樹科技）", "2432.HK": "Dobot（越疆）",
    "BZ=F": "ブレント原油（先物・連続限月）", "CL=F": "WTI原油（先物・期近）",
}

# Universe of the Yahoo predefined screeners, written into the JSON so the
# reader knows what the ranking covers (small caps are excluded).
SCREENER_UNIVERSE = "米国株・時価総額20億ドル以上・株価5ドル以上（Yahoo 定義済みスクリーナー）"

# China screeners (custom Yahoo queries). Market cap is in the local currency.
# A-shares have daily price limits (±10%, ±20% on STAR/ChiNext), so several
# stocks can tie at the limit; the top 3 is then just three of them.
CN_SCREENS = {
    "a_shares": {
        "exchanges": ["SHH", "SHZ"], "min_cap": 1e10, "min_price": 1,
        "universe": "中国A株（上海・深セン）・時価総額100億元以上・株価1元以上（値幅制限あり：±10%、科創板・創業板は±20%）",
    },
    "hk": {
        "exchanges": ["HKG"], "min_cap": 1e10, "min_price": 1,
        "universe": "香港株・時価総額100億香港ドル以上・株価1香港ドル以上",
    },
}

# ---- Weather code map (WMO -> Japanese) ---------------------------------
WMO = {
    0: "快晴", 1: "晴れ", 2: "晴れ時々曇り", 3: "曇り",
    45: "霧", 48: "着氷性の霧",
    51: "弱い霧雨", 53: "霧雨", 55: "強い霧雨",
    56: "弱い着氷性霧雨", 57: "着氷性霧雨",
    61: "弱い雨", 63: "雨", 65: "強い雨",
    66: "弱い着氷性の雨", 67: "着氷性の雨",
    71: "弱い雪", 73: "雪", 75: "強い雪", 77: "霧雪",
    80: "にわか雨", 81: "やや強いにわか雨", 82: "激しいにわか雨",
    85: "にわか雪", 86: "強いにわか雪",
    95: "雷雨", 96: "雷を伴うひょう", 99: "激しい雷を伴うひょう",
}
WD = ["月", "火", "水", "木", "金", "土", "日"]


# ---- Pure transforms (unit-testable, no network) ------------------------
def parse_open_meteo(data):
    d = data["daily"]
    out = []
    for i, day in enumerate(d["time"]):
        dt = datetime.strptime(day, "%Y-%m-%d")
        code = d["weathercode"][i]
        out.append({
            "date": day,
            "wday": WD[dt.weekday()],
            "tmax": d["temperature_2m_max"][i],
            "tmin": d["temperature_2m_min"][i],
            "pop": d["precipitation_probability_max"][i],
            "code": code,
            "label": WMO.get(code, f"code{code}"),
        })
    return out


def parse_jma_tokyo_text(data, area_name="東京地方"):
    """Extract the official forecast text for a JMA sub-area (default 東京地方)."""
    ts = data[0]["timeSeries"]
    for series in ts:
        defines = series.get("timeDefines", [])
        for area in series.get("areas", []):
            if area.get("area", {}).get("name") == area_name and "weathers" in area:
                res = []
                for j, w in enumerate(area["weathers"]):
                    date = defines[j][:10] if j < len(defines) else ""
                    # JMA separates tokens with U+3000; collapse all whitespace
                    res.append({"date": date, "text": "".join(w.split())})
                return res
    return []


# ---- Network fetchers ----------------------------------------------------
def get_with_retry(url, tries=3, timeout=30, **kw):
    """GET with a few retries; Open-Meteo occasionally times out on the runner."""
    last = None
    for i in range(tries):
        try:
            r = requests.get(url, timeout=timeout, **kw)
            r.raise_for_status()
            return r
        except Exception as e:
            last = e
            if i < tries - 1:
                import time
                time.sleep(5 * (i + 1))
    raise last


def fetch_weather():
    om = get_with_retry(
        "https://api.open-meteo.com/v1/forecast",
        params={
            "latitude": LAT, "longitude": LON,
            "daily": "temperature_2m_max,temperature_2m_min,"
                     "precipitation_probability_max,weathercode",
            "timezone": "Asia/Tokyo",
            "forecast_days": 7,
        },
    )
    daily = parse_open_meteo(om.json())

    jma_text = []
    try:
        j = requests.get(
            "https://www.jma.go.jp/bosai/forecast/data/forecast/130000.json",
            timeout=20,
        )
        j.raise_for_status()
        jma_text = parse_jma_tokyo_text(j.json())
    except Exception as e:  # JMA text is a nice-to-have; don't fail weather over it
        jma_text = [{"error": f"jma: {e}"}]

    return {"source": "open-meteo + JMA", "daily": daily, "jma_text_tokyo": jma_text}


def fetch_quotes(tickers, recent=0):
    """Last close vs previous close. recent>0 also returns the last N daily closes
    with dates (used for futures, whose continuous contract can jump on a roll)."""
    import yfinance as yf  # lazy import so the module loads without yfinance installed
    out = []
    for t in tickers:
        try:
            h = yf.Ticker(t).history(period="7d", interval="1d")
            closes = h["Close"].dropna()
            if len(closes) < 2:
                # Some China/HK indices (seen: 000300.SS, HSTECH.HK) come back with a
                # single row for 7d; a longer window usually has the previous close.
                h = yf.Ticker(t).history(period="1mo", interval="1d")
                closes = h["Close"].dropna()
            price = float(closes.iloc[-1])
            as_of = closes.index[-1].strftime("%Y-%m-%d")
            extra = {"as_of": as_of}
            if recent:
                extra["recent"] = [{"date": ix.strftime("%Y-%m-%d"), "close": round(float(v), 2)}
                                   for ix, v in closes.tail(recent).items()]
            if len(closes) < 2:
                # e.g. first trading day after a ticker change: no previous close yet
                out.append({
                    "ticker": t, "name": NAMES.get(t, t),
                    "price": round(price, 2), "prev_close": None,
                    "change": None, "pct": None, **extra,
                })
                continue
            prev = float(closes.iloc[-2])
            chg = price - prev
            pct = (chg / prev * 100) if prev else 0.0
            out.append({
                "ticker": t, "name": NAMES.get(t, t),
                "price": round(price, 2), "prev_close": round(prev, 2),
                "change": round(chg, 2), "pct": round(pct, 2), **extra,
            })
        except Exception as e:
            out.append({"ticker": t, "name": NAMES.get(t, t), "error": str(e)})
    return out


def parse_screen_quotes(quotes, n=3, local_currency=False):
    """Turn Yahoo screener quote dicts into the movers row format.
    local_currency=True (China/HK): market cap is in the quote's own currency,
    so it goes under market_cap_b with a currency field instead of *_busd."""
    out = []
    for q in quotes[:n]:
        pct = q.get("regularMarketChangePercent")
        price = q.get("regularMarketPrice")
        cap = q.get("marketCap")
        row = {
            "ticker": q.get("symbol"),
            "name": q.get("longName") or q.get("shortName") or q.get("symbol"),
            "price": round(float(price), 2) if price is not None else None,
            "pct": round(float(pct), 2) if pct is not None else None,
        }
        if local_currency:
            row["market_cap_b"] = round(cap / 1e9, 1) if cap else None
            row["currency"] = q.get("currency")
        else:
            row["market_cap_busd"] = round(cap / 1e9, 1) if cap else None
        row["exchange"] = q.get("fullExchangeName")
        out.append(row)
    return out


def china_screen_query(exchanges, min_cap, min_price):
    """Custom Yahoo screener query for one market (A-shares or Hong Kong)."""
    from yfinance import EquityQuery
    ex = (EquityQuery("eq", ["exchange", exchanges[0]]) if len(exchanges) == 1
          else EquityQuery("is-in", ["exchange", *exchanges]))
    return EquityQuery("and", [
        ex,
        EquityQuery("gte", ["intradaymarketcap", min_cap]),
        EquityQuery("gte", ["intradayprice", min_price]),
        EquityQuery("gt", ["dayvolume", 0]),   # skip halted stocks
    ])


def fetch_movers_china(n=3):
    import yfinance as yf
    out = {"source": "yahoo-screener(custom)"}
    for key, cfg in CN_SCREENS.items():
        q = china_screen_query(cfg["exchanges"], cfg["min_cap"], cfg["min_price"])

        def top(asc):
            res = yf.screen(q, size=max(n, 10), sortField="percentchange", sortAsc=asc)
            return parse_screen_quotes(res.get("quotes", []), n, local_currency=True)

        out[key] = {"universe": cfg["universe"], "gainers": top(False), "losers": top(True)}
    return out


def fetch_movers_yahoo(n=3):
    import yfinance as yf

    def top(name):
        res = yf.screen(name, count=max(n, 10))
        return parse_screen_quotes(res.get("quotes", []), n)

    return {
        "source": "yahoo-screener",
        "universe": SCREENER_UNIVERSE,
        "gainers": top("day_gainers"),
        "losers": top("day_losers"),
    }


def fetch_movers_fmp(key, n=3):
    base = "https://financialmodelingprep.com/api/v3/stock_market"

    def top(url):
        r = requests.get(url, params={"apikey": key}, timeout=20)
        r.raise_for_status()
        rows = r.json()
        return [{
            "ticker": i.get("symbol"), "name": i.get("name"),
            "price": i.get("price"), "pct": i.get("changesPercentage"),
        } for i in rows[:n]]

    return {"source": "fmp", "universe": "米国株（FMP）",
            "gainers": top(f"{base}/gainers"), "losers": top(f"{base}/losers")}


# ---- Main ----------------------------------------------------------------
def main():
    now = datetime.now(JST)
    errors = []

    weather = None
    try:
        weather = fetch_weather()
    except Exception as e:
        errors.append(f"weather: {e}")

    indices = watchlist = None
    try:
        indices = fetch_quotes(INDICES)
        watchlist = {"space": fetch_quotes(SPACE), "ai_semi": fetch_quotes(AI_SEMI),
                     "robotics": fetch_quotes(ROBOTICS)}
    except Exception as e:
        errors.append(f"quotes: {e}")

    commodities = None
    try:
        bz, bz_month = brent_front_ticker(now)
        NAMES[bz] = f"ブレント原油（先物・{bz_month}限）"
        brent = fetch_quotes([bz], recent=5)
        if "error" in brent[0] or brent[0].get("pct") is None:
            errors.append(f"commodities: {bz} unavailable, fell back to BZ=F")
            brent = fetch_quotes(["BZ=F"], recent=5)
        commodities = brent + fetch_quotes(["CL=F"], recent=5)
    except Exception as e:
        errors.append(f"commodities: {e}")

    # Movers: FMP if a key is set, otherwise (or if FMP fails) the Yahoo screener.
    movers = None
    fmp_key = os.environ.get("FMP_API_KEY")
    if fmp_key:
        try:
            movers = fetch_movers_fmp(fmp_key)
        except Exception as e:
            errors.append(f"movers(fmp): {e}")
    if movers is None:
        try:
            movers = fetch_movers_yahoo()
        except Exception as e:
            errors.append(f"movers(yahoo): {e}")

    # China / Hong Kong: same shape as the US block (indices, watchlist, movers).
    china = {"indices": None, "watchlist": None, "movers": None}
    try:
        china["indices"] = fetch_quotes(CN_INDICES)
        china["watchlist"] = {"bigtech": fetch_quotes(CN_BIGTECH),
                              "ai": fetch_quotes(CN_AI),
                              "ai_semi": fetch_quotes(CN_AI_SEMI),
                              "robotics": fetch_quotes(CN_ROBOTICS)}
    except Exception as e:
        errors.append(f"china quotes: {e}")
    try:
        china["movers"] = fetch_movers_china()
    except Exception as e:
        errors.append(f"movers(china): {e}")

    payload = {
        "generated_at_jst": now.isoformat(timespec="seconds"),
        "generated_at_utc": now.astimezone(timezone.utc).isoformat(timespec="seconds"),
        "location": {"name": LOCATION_NAME, "lat": LAT, "lon": LON},
        "weather": weather,
        "markets": {"indices": indices, "watchlist": watchlist,
                    "commodities": commodities, "movers": movers,
                    "china": china},
        "errors": errors,
    }

    os.makedirs("data", exist_ok=True)
    with open("data/briefing.json", "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)

    print(f"Wrote data/briefing.json (errors: {len(errors)})")
    for e in errors:
        print("  -", e)


if __name__ == "__main__":
    main()
