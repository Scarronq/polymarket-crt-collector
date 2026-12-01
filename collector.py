# Polymarket BTC Up/Down - paper-data collector (GitHub Actions / local).
# Does not trade, needs no Polymarket keys. Only records data.
import os, json, time, glob, signal, subprocess
from datetime import datetime, timedelta, timezone
import numpy as np
import pandas as pd
import requests

RUN_MINUTES = float(os.environ.get("RUN_MINUTES", "335"))
FINAL_WAIT_SEC = int(os.environ.get("FINAL_WAIT_SEC", "600"))
SYNC_MINUTES = float(os.environ.get("SYNC_MINUTES", "10"))
QUOTE_POLL_SECONDS = 4
MARKET_REFRESH_SEC = 90
DISCOVERY_HOURS = 4.5
SNAPSHOT_MAX_DELAY = 90
QUOTES_PART_MINUTES = 30

DATA_REPO_DIR = os.environ.get("DATA_REPO_DIR", "")
BASE_DIR = DATA_REPO_DIR or "./data"
RUN_ID = os.environ.get("RUN_ID") or datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
RUN_DIR = os.path.join(BASE_DIR, "runs", RUN_ID)

GAMMA = "https://gamma-api.polymarket.com"
CLOB = "https://clob.polymarket.com"
KLINE_SOURCES = [
    ("binance_futures", "https://fapi.binance.com/fapi/v1/klines", "https://fapi.binance.com/fapi/v1/ticker/price"),
    ("binance_spot_vision", "https://data-api.binance.vision/api/v3/klines", "https://data-api.binance.vision/api/v3/ticker/price"),
]
SERIES_INFO = {
    "btc-up-or-down-5m": (5, "5m"),
    "btc-up-or-down-15m": (15, "15m"),
    "btc-up-or-down-hourly": (60, "1h"),
    "btc-up-or-down-4h": (240, "4h"),
}
INTERVAL_MIN = {"5m": 5, "15m": 15, "1h": 60, "4h": 240}

os.makedirs(RUN_DIR, exist_ok=True)
F_SNAP = os.path.join(RUN_DIR, "market_snapshots.csv")
F_RES = os.path.join(RUN_DIR, "market_results.csv")
F_MARKETS = os.path.join(RUN_DIR, "markets_seen.csv")
F_LOG = os.path.join(RUN_DIR, "collector_log.txt")

COLS_SNAP = ["market_id","series","start_time","end_time","snapshot_ts","delay_sec","late","btc_price","kline_source"] + \
    [f"{p}_{k}" for p in ("up","down") for k in ("best_bid","best_ask","mid","spread","bid_size","ask_size","valid_book")] + \
    ["last_close","ref_high","ref_low","sweep_high","sweep_low","sweep_close","crt_short","crt_long","ret_1","ret_3",
     "rsi14","atr14","vol_ratio","bb_pct_b","ema12_gt_ema26","trend_1h"]
COLS_QUOTES = ["ts","market_id","series","side","best_bid","best_ask","mid","spread","bid_size","ask_size","valid_book"]
COLS_RES = ["market_id","series","start_time","end_time","outcome","up_final","down_final","resolved_checked_at"]
COLS_MARKETS = ["market_id","event_id","event_slug","title","series","start_time","end_time","up_token","down_token",
                "fee_rate_api","fee_raw"]

session = requests.Session()
session.headers.update({"User-Agent": "Mozilla/5.0"})


def now_utc():
    return datetime.now(timezone.utc)


def log(msg):
    line = f"[{now_utc().strftime('%Y-%m-%d %H:%M:%S')}] {msg}"
    print(line, flush=True)
    try:
        with open(F_LOG, "a") as f:
            f.write(line + "\n")
    except Exception:
        pass


def get_json(url, params=None, retries=3, quiet=False):
    for attempt in range(retries):
        try:
            r = session.get(url, params=params, timeout=15)
            if r.status_code == 429:
                time.sleep(2 ** attempt)
                continue
            if r.status_code in (400, 404, 422, 451):
                if not quiet:
                    log(f"HTTP {r.status_code} for {url} {params if params else ''}")
                return None
            r.raise_for_status()
            return r.json()
        except Exception as e:
            if attempt == retries - 1 and not quiet:
                log(f"request failed: {url} -> {e}")
            time.sleep(1 + attempt)
    return None


def safe_json(v):
    if isinstance(v, str):
        try:
            return json.loads(v)
        except Exception:
            return []
    return v or []


def append_csv(path, rows, columns):
    if not rows:
        return
    df = pd.DataFrame(rows).reindex(columns=columns)
    df.to_csv(path, mode="a", header=not os.path.exists(path), index=False)


def git(*args):
    return subprocess.run(["git", "-C", DATA_REPO_DIR, *args], capture_output=True, text=True, timeout=180)


def git_setup():
    if not DATA_REPO_DIR:
        return
    git("config", "user.name", "collector-bot")
    git("config", "user.email", "collector-bot@users.noreply.github.com")


def sync_to_repo(message):
    if not DATA_REPO_DIR:
        return False
    try:
        git("add", "-A")
        if git("diff", "--cached", "--quiet").returncode == 0:
            return True
        c = git("commit", "-m", message)
        if c.returncode != 0:
            log(f"git commit failed: {c.stderr.strip()[:200]}")
            return False
        p = None
        for attempt in range(5):
            git("pull", "--rebase")
            p = git("push")
            if p.returncode == 0:
                return True
            time.sleep(3 + attempt * 4)
        log(f"git push failed: {p.stderr.strip()[:300] if p else ''}")
    except Exception as e:
        log(f"sync error: {e}")
    return False


def read_ids(pattern, col="market_id"):
    ids = set()
    for p in glob.glob(os.path.join(BASE_DIR, "runs", "*", pattern)):
        try:
            ids |= set(pd.read_csv(p, usecols=[col], dtype=str)[col])
        except Exception:
            pass
    return ids


def load_markets_from_disk(ids):
    out = {}
    for p in glob.glob(os.path.join(BASE_DIR, "runs", "*", "markets_seen.csv")):
        try:
            df = pd.read_csv(p, dtype=str)
        except Exception:
            continue
        for r in df.to_dict("records"):
            mid = str(r["market_id"])
            if mid in ids and mid not in out:
                r["start_time"] = pd.to_datetime(r["start_time"], utc=True)
                r["end_time"] = pd.to_datetime(r["end_time"], utc=True)
                out[mid] = r
    return out


def quotes_path():
    part = int((time.time() - T0) // (QUOTES_PART_MINUTES * 60))
    return os.path.join(RUN_DIR, f"quotes_{part:03d}.csv")


def parse_book(data):
    if not data:
        return None
    try:
        bids = [(float(b["price"]), float(b.get("size", 0))) for b in data.get("bids", [])]
        asks = [(float(a["price"]), float(a.get("size", 0))) for a in data.get("asks", [])]
        bids = [x for x in bids if x[1] > 0]
        asks = [x for x in asks if x[1] > 0]
        if not bids or not asks:
            return None
        bb = max(bids, key=lambda x: x[0])
        ba = min(asks, key=lambda x: x[0])
        if ba[0] < bb[0]:
            return None
        return dict(best_bid=bb[0], best_ask=ba[0], mid=(bb[0] + ba[0]) / 2,
                    spread=ba[0] - bb[0], bid_size=bb[1], ask_size=ba[1],
                    valid_book=int((ba[0] - bb[0]) <= 0.20 and bb[0] >= 0.02 and ba[0] <= 0.98))
    except Exception:
        return None


def get_book(token_id):
    return parse_book(get_json(f"{CLOB}/book", params={"token_id": token_id}, quiet=True))


KLINE_SOURCE_IDX = [0]


def get_klines(interval, limit=250):
    order = list(range(len(KLINE_SOURCES)))
    order = order[KLINE_SOURCE_IDX[0]:] + order[:KLINE_SOURCE_IDX[0]]
    for idx in order:
        name, url, _ = KLINE_SOURCES[idx]
        data = get_json(url, params={"symbol": "BTCUSDT", "interval": interval, "limit": limit},
                        retries=2, quiet=True)
        if data:
            KLINE_SOURCE_IDX[0] = idx
            now_ms = int(now_utc().timestamp() * 1000)
            out = []
            for k in data:
                if int(k[6]) < now_ms:
                    out.append(dict(open_time=int(k[0]), open=float(k[1]), high=float(k[2]),
                                    low=float(k[3]), close=float(k[4]), volume=float(k[5])))
            return out, name
    return [], None


def get_btc_price():
    name, _, turl = KLINE_SOURCES[KLINE_SOURCE_IDX[0]]
    d = get_json(turl, params={"symbol": "BTCUSDT"}, retries=2, quiet=True)
    try:
        return float(d["price"])
    except Exception:
        return None


def ema(arr, span):
    return pd.Series(arr).ewm(span=span, adjust=False).mean().values


def rsi_wilder(closes, period=14):
    if len(closes) < period + 2:
        return np.nan
    s = pd.Series(closes)
    d = s.diff()
    up = d.clip(lower=0).ewm(alpha=1 / period, adjust=False).mean()
    dn = (-d.clip(upper=0)).ewm(alpha=1 / period, adjust=False).mean()
    rs = up.iloc[-1] / dn.iloc[-1] if dn.iloc[-1] != 0 else np.inf
    return float(100 - 100 / (1 + rs))


def atr_val(c, period=14):
    if len(c) < period + 2:
        return np.nan
    h = np.array([x["high"] for x in c]); l = np.array([x["low"] for x in c]); cl = np.array([x["close"] for x in c])
    tr = np.maximum(h[1:] - l[1:], np.maximum(abs(h[1:] - cl[:-1]), abs(l[1:] - cl[:-1])))
    return float(pd.Series(tr).ewm(alpha=1 / period, adjust=False).mean().iloc[-1])


def candles_before(candles, interval, t_start):
    ms = INTERVAL_MIN[interval] * 60 * 1000
    t_ms = int(t_start.timestamp() * 1000)
    return [c for c in candles if c["open_time"] + ms <= t_ms]


def compute_features(c, trend_1h):
    f = {}
    if len(c) < 30:
        return f
    closes = [x["close"] for x in c]
    ref, sw = c[-2], c[-1]
    f["last_close"] = sw["close"]
    f["ref_high"], f["ref_low"] = ref["high"], ref["low"]
    f["sweep_high"], f["sweep_low"], f["sweep_close"] = sw["high"], sw["low"], sw["close"]
    f["crt_short"] = int(sw["high"] > ref["high"] and sw["close"] < ref["high"])
    f["crt_long"] = int(sw["low"] < ref["low"] and sw["close"] > ref["low"])
    f["ret_1"] = closes[-1] / closes[-2] - 1
    f["ret_3"] = closes[-1] / closes[-4] - 1
    f["rsi14"] = rsi_wilder(closes)
    f["atr14"] = atr_val(c)
    vols = [x["volume"] for x in c[-21:-1]]
    f["vol_ratio"] = sw["volume"] / np.mean(vols) if np.mean(vols) > 0 else np.nan
    w = np.array(closes[-20:])
    mu, sd = w.mean(), w.std()
    f["bb_pct_b"] = (closes[-1] - (mu - 2 * sd)) / (4 * sd) if sd > 0 else np.nan
    e12, e26 = ema(closes, 12), ema(closes, 26)
    f["ema12_gt_ema26"] = int(e12[-1] > e26[-1])
    f["trend_1h"] = trend_1h
    return f


def trend_from_1h(c1h):
    if len(c1h) < 210:
        return 0
    cl = [x["close"] for x in c1h]
    e50, e200 = ema(cl, 50)[-1], ema(cl, 200)[-1]
    return 1 if e50 > e200 else (-1 if e50 < e200 else 0)


def fee_info(m, ev):
    fs = m.get("feeSchedule") or ev.get("feeSchedule")
    if isinstance(fs, str):
        try:
            fs = json.loads(fs)
        except Exception:
            pass
    rate = fs.get("rate") if isinstance(fs, dict) else None
    raw = {}
    if fs:
        raw["feeSchedule"] = fs
    for k in ("feesEnabled", "feeType", "takerBaseFee", "makerBaseFee"):
        if k in m:
            raw[k] = m[k]
    return rate, (json.dumps(raw)[:400] if raw else "")


def discover_markets():
    now = now_utc()
    rows, offset = [], 0
    while offset <= 500:
        params = dict(limit=100, offset=offset, closed="false",
                      end_date_min=(now - timedelta(minutes=2)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                      end_date_max=(now + timedelta(hours=DISCOVERY_HOURS)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                      order="endDate", ascending="true")
        events = get_json(f"{GAMMA}/events", params=params)
        if not events:
            break
        for ev in events:
            series = ev.get("seriesSlug")
            if not series:
                sl = safe_json(ev.get("series"))
                series = sl[0].get("slug") if sl else None
            if series not in SERIES_INFO:
                continue
            end = pd.to_datetime(ev.get("endDate"), utc=True, errors="coerce")
            if pd.isna(end):
                continue
            win = SERIES_INFO[series][0]
            start = end - timedelta(minutes=win)
            for m in ev.get("markets", []) or []:
                outs, toks = safe_json(m.get("outcomes")), safe_json(m.get("clobTokenIds"))
                if len(outs) < 2 or len(toks) < 2:
                    continue
                up = down = None
                for o, t in zip(outs, toks):
                    if str(o).strip().lower() == "up":
                        up = t
                    elif str(o).strip().lower() == "down":
                        down = t
                if not up or not down:
                    continue
                rate, raw = fee_info(m, ev)
                rows.append(dict(market_id=str(m.get("id")), event_id=ev.get("id"), event_slug=ev.get("slug"),
                                 title=ev.get("title"), series=series, start_time=start, end_time=end,
                                 up_token=up, down_token=down, fee_rate_api=rate, fee_raw=raw))
        if len(events) < 100:
            break
        offset += 100
    return rows


def check_resolution(mk):
    d = get_json(f"{GAMMA}/markets/{mk['market_id']}", quiet=True)
    if not d and mk.get("event_slug"):
        ev = get_json(f"{GAMMA}/events", params={"slug": mk["event_slug"]}, quiet=True)
        if ev:
            for m in (ev[0].get("markets") or []):
                if str(m.get("id")) == mk["market_id"]:
                    d = m
    if not d:
        return None
    outs, prices = safe_json(d.get("outcomes")), safe_json(d.get("outcomePrices"))
    if len(outs) != len(prices) or not outs:
        return None
    try:
        pr = {str(o).strip().lower(): float(p) for o, p in zip(outs, prices)}
    except Exception:
        return None
    up, down = pr.get("up"), pr.get("down")
    if up is None or down is None:
        return None
    if up >= 0.99 and down <= 0.01:
        return "Up", up, down
    if down >= 0.99 and up <= 0.01:
        return "Down", up, down
    return None


def take_snapshot(mk, delay_sec):
    series = mk["series"]
    interval = SERIES_INFO[series][1]
    cs, src = get_klines(interval)
    c1h, _ = get_klines("1h", 250)
    if not cs:
        log(f"no klines for {series}; snapshot skipped")
        return None
    cs = candles_before(cs, interval, mk["start_time"])
    c1h = candles_before(c1h, "1h", mk["start_time"])
    feats = compute_features(cs, trend_from_1h(c1h))
    up, down = get_book(mk["up_token"]), get_book(mk["down_token"])
    row = dict(market_id=mk["market_id"], series=series, start_time=mk["start_time"], end_time=mk["end_time"],
               snapshot_ts=now_utc(), delay_sec=round(delay_sec, 1), late=int(delay_sec > SNAPSHOT_MAX_DELAY),
               btc_price=get_btc_price(), kline_source=src)
    for pref, b in (("up", up), ("down", down)):
        for k in ("best_bid", "best_ask", "mid", "spread", "bid_size", "ask_size", "valid_book"):
            row[f"{pref}_{k}"] = b[k] if b else np.nan
    row.update(feats)
    return row


def try_resolve(mid, m, res_done, stats):
    r = check_resolution(m)
    if not r:
        return False
    append_csv(F_RES, [dict(market_id=mid, series=m["series"], start_time=m["start_time"],
                            end_time=m["end_time"], outcome=r[0], up_final=r[1], down_final=r[2],
                            resolved_checked_at=now_utc())], COLS_RES)
    res_done.add(mid)
    stats["resolved"] += 1
    return True


T0 = time.time()


def main():
    global T0
    T0 = time.time()
    git_setup()
    run_seconds = RUN_MINUTES * 60
    log(f"START | run_id={RUN_ID} | {RUN_MINUTES} min | dir={RUN_DIR} | sync={'git' if DATA_REPO_DIR else 'off'}")

    snap_done = read_ids("market_snapshots.csv")
    res_done = read_ids("market_results.csv")
    seen_saved = read_ids("markets_seen.csv")
    markets = load_markets_from_disk(snap_done - res_done)
    own_snaps = set()
    next_check, last_refresh, last_sync = {}, 0, time.time()
    stats = dict(quotes=0, valid=0, snaps=0, resolved=0)
    log(f"loaded: snapshots {len(snap_done)} | results {len(res_done)} | pending markets {len(markets)}")

    def stop(*_):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, stop)

    try:
        while time.time() - T0 < run_seconds:
            loop_start = time.time()
            try:
                now = now_utc()
                if time.time() - last_refresh >= MARKET_REFRESH_SEC:
                    found = discover_markets()
                    for r in found:
                        markets.setdefault(r["market_id"], r)
                    last_refresh = time.time()
                    new_rows = [markets[i] for i in markets if i not in seen_saved]
                    append_csv(F_MARKETS, new_rows, COLS_MARKETS)
                    seen_saved.update(r["market_id"] for r in new_rows)
                    log(f"markets known: {len(markets)} | found now: {len(found)} | "
                        f"by series: {pd.Series([r['series'] for r in found]).value_counts().to_dict() if found else {}}")

                live = [m for m in markets.values()
                        if m["start_time"] - timedelta(seconds=5) <= now < m["end_time"]]

                for m in live:
                    if m["market_id"] not in snap_done and now_utc() >= m["start_time"]:
                        delay = (now_utc() - m["start_time"]).total_seconds()
                        snap = take_snapshot(m, delay)
                        if snap:
                            append_csv(F_SNAP, [snap], COLS_SNAP)
                            snap_done.add(m["market_id"])
                            own_snaps.add(m["market_id"])
                            stats["snaps"] += 1
                            log(f"snapshot {m['series']} {m['market_id']} | delay {delay:.0f}s | "
                                f"up bid/ask {snap.get('up_best_bid')}/{snap.get('up_best_ask')} | "
                                f"crt_long={snap.get('crt_long')} crt_short={snap.get('crt_short')}")

                q_rows = []
                for m in live:
                    for side, tok in (("UP", m["up_token"]), ("DOWN", m["down_token"])):
                        b = get_book(tok)
                        if b:
                            q_rows.append(dict(ts=now_utc(), market_id=m["market_id"], series=m["series"], side=side, **b))
                append_csv(quotes_path(), q_rows, COLS_QUOTES)
                stats["quotes"] += len(q_rows)
                stats["valid"] += sum(r["valid_book"] for r in q_rows)

                for mid in list(snap_done - res_done):
                    m = markets.get(mid)
                    if not m:
                        continue
                    if now_utc() < m["end_time"] + timedelta(seconds=30) or time.time() < next_check.get(mid, 0):
                        continue
                    if not try_resolve(mid, m, res_done, stats):
                        next_check[mid] = time.time() + 45

                if int(time.time() - T0) % 300 < QUOTE_POLL_SECONDS + 1:
                    vr = stats["valid"] / stats["quotes"] if stats["quotes"] else 0
                    log(f"STATUS | quotes {stats['quotes']} (valid book {vr:.0%}) | snapshots {stats['snaps']} | "
                        f"resolved {stats['resolved']} | pending {len(snap_done - res_done)}")

                if time.time() - last_sync >= SYNC_MINUTES * 60:
                    ok = sync_to_repo(f"run {RUN_ID}: {now_utc().strftime('%Y-%m-%d %H:%M')} UTC")
                    last_sync = time.time()
                    if ok:
                        snap_done |= read_ids("market_snapshots.csv")
                        res_done |= read_ids("market_results.csv")
            except KeyboardInterrupt:
                raise
            except Exception as e:
                log(f"loop error: {type(e).__name__}: {e}")
                time.sleep(5)
            time.sleep(max(0.5, QUOTE_POLL_SECONDS - (time.time() - loop_start)))

        log("collection finished; waiting for last results of own snapshots...")
        wait_until = time.time() + FINAL_WAIT_SEC
        while time.time() < wait_until and (own_snaps - res_done):
            for mid in list(own_snaps - res_done):
                m = markets.get(mid)
                if m and now_utc() > m["end_time"] + timedelta(seconds=30):
                    try_resolve(mid, m, res_done, stats)
            time.sleep(min(20, max(1, wait_until - time.time())))
    except KeyboardInterrupt:
        log("interrupted; saving data")
    finally:
        log(f"DONE | snapshots {stats['snaps']} | resolved {stats['resolved']} | quotes {stats['quotes']}")
        sync_to_repo(f"run {RUN_ID}: final")


if __name__ == "__main__":
    main()
