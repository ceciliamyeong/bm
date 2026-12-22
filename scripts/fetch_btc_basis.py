# -*- coding: utf-8 -*-
"""
BM Institutional Positioning - CME 비트코인 선물 베이시스(근사) + 현물 일별 종가 수집

- 출처: Yahoo Finance chart API 직접 HTTP 호출 (User-Agent 헤더, yfinance 미사용)
    선물: BTC=F (CME 비트코인 선물 연속 근월물) / 현물: BTC-USD
- 베이시스 = 같은 시각(시간봉)의 선물/현물 - 1 을 UTC 일자별로 평균
    * 일봉 종가끼리 비교하면 마감 시각이 2~3시간 어긋나 노이즈가 커서 시간봉을 맞춰 씀
    * 시간봉은 최근 약 730일만 제공됨 -> CSV에 upsert로 누적
    * 시간봉 수집이 실패하면 일봉 종가 방식으로 대체 (method=daily_close 로 표시)
- 연율화 = 베이시스 / 만기까지 일수 x 365. 만기는 CME 규칙(계약월 마지막 금요일)으로 계산.
    야후 연속물의 실제 롤 시점과 며칠 어긋날 수 있어 만기 5일 미만은 연율화하지 않음
- 근사치임: 추세·방향 확인용. 정밀한 베이시스 수치로 인용하지 말 것

실행 (레포 루트에서):   python scripts/fetch_btc_basis.py
출력: out/cftc/btc_basis_daily.csv
      out/cftc/price_history.json   (BTC·ETH 일별 종가, 2018년부터 - 대시보드 가격 겹치기용)
"""
import argparse
import calendar
import csv
import json
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote

import requests

CHART_URL = "https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/126.0 Safari/537.36",
    "Accept": "application/json",
}
FUT, SPOT = "BTC=F", "BTC-USD"
MIN_MATCHED_HOURS = 6     # 하루에 맞물린 시간봉이 이보다 적으면 그날 베이시스는 비움
MIN_DTE_FOR_ANNUAL = 5    # 만기까지 일수가 이보다 적으면 연율화하지 않음

PRICE_SYMBOLS = {"BTC": "BTC-USD", "ETH": "ETH-USD"}
PRICE_START = date(2018, 1, 1)

COLUMNS = ["date", "spot_close", "basis_pct", "matched_hours", "dte", "basis_ann_pct", "method"]


def yahoo_chart(symbol, rng, interval, retries=3):
    url = CHART_URL.format(symbol=quote(symbol, safe=""))
    params = {"range": rng, "interval": interval, "includePrePost": "false"}
    last = None
    for attempt in range(1, retries + 1):
        try:
            r = requests.get(url, params=params, headers=HEADERS, timeout=30)
            if r.status_code in (400, 422):  # 범위 초과 등 - 재시도해도 같음
                raise ValueError("HTTP %d: %s" % (r.status_code, r.text[:200]))
            r.raise_for_status()
            chart = r.json().get("chart") or {}
            if chart.get("error"):
                raise ValueError(str(chart["error"])[:200])
            res = chart["result"][0]
            ts = res.get("timestamp") or []
            closes = res["indicators"]["quote"][0].get("close") or []
            pts = [(int(t), float(c)) for t, c in zip(ts, closes) if c is not None]
            if not pts:
                raise ValueError("no data points")
            return pts
        except ValueError as e:
            raise RuntimeError("%s %s/%s: %s" % (symbol, rng, interval, e))
        except Exception as e:  # noqa: BLE001
            last = e
            print("  [retry %d/%d] %s: %s" % (attempt, retries, symbol, e))
            time.sleep(5 * attempt)
    raise RuntimeError("%s %s/%s: %s" % (symbol, rng, interval, last))


def yahoo_chart_any(symbol, ranges, interval):
    err = None
    for rng in ranges:
        try:
            pts = yahoo_chart(symbol, rng, interval)
            print("  %s %s/%s: %d points" % (symbol, rng, interval, len(pts)))
            return pts
        except RuntimeError as e:
            err = e
            print("  skip %s" % e)
    raise err


def utc_date(ts):
    return datetime.fromtimestamp(ts, tz=timezone.utc).date()


def last_friday(y, m):
    d = date(y, m, calendar.monthrange(y, m)[1])
    while d.weekday() != 4:
        d -= timedelta(days=1)
    return d


def days_to_expiry(d):
    exp = last_friday(d.year, d.month)
    if d > exp:
        y, m = (d.year + 1, 1) if d.month == 12 else (d.year, d.month + 1)
        exp = last_friday(y, m)
    return (exp - d).days


def hourly_basis():
    """같은 시각 시간봉을 맞춰 일별 평균 베이시스(%) 계산 -> {date: (basis_pct, matched_hours)}"""
    ranges = ["730d", "729d", "720d", "365d", "60d"]
    fut = {t // 3600 * 3600: c for t, c in yahoo_chart_any(FUT, ranges, "1h")}
    spot = {t // 3600 * 3600: c for t, c in yahoo_chart_any(SPOT, ranges, "1h")}
    per_day = {}
    for t, f in fut.items():
        s = spot.get(t)
        if s:
            per_day.setdefault(utc_date(t), []).append(f / s - 1)
    return {d: (sum(v) / len(v) * 100, len(v)) for d, v in per_day.items() if len(v) >= MIN_MATCHED_HOURS}


def daily_close_basis(spot_daily):
    """대체 방식: 일봉 종가끼리 비교 (마감 시각 불일치로 노이즈 큼)"""
    out = {}
    for t, f in yahoo_chart_any(FUT, ["2y", "1y"], "1d"):
        d = utc_date(t)
        s = spot_daily.get(d)
        if s:
            out[d] = (f / s - 1) * 100
    return out


def fetch_price_history(today):
    """대시보드용 일별 종가. 범위가 길면 야후가 월봉으로 줄여 주는 경우가 있어 간격을 확인한다."""
    out = {}
    for asset, sym in PRICE_SYMBOLS.items():
        best = None
        for rng in ("max", "10y", "5y"):
            try:
                pts = yahoo_chart(sym, rng, "1d")
            except RuntimeError as e:
                print("  skip %s" % e)
                continue
            days = sorted({utc_date(t): c for t, c in pts}.items())
            days = [(d, c) for d, c in days if PRICE_START <= d < today]
            gaps = sorted((days[i + 1][0] - days[i][0]).days for i in range(len(days) - 1))
            if len(days) > 300 and gaps[len(gaps) // 2] <= 2:   # 중앙 간격 2일 이하 = 일봉
                best = days
                print("  %s %s/1d: %d days (%s ~ %s)" % (sym, rng, len(days), days[0][0], days[-1][0]))
                break
            print("  skip %s %s: 일봉이 아님" % (sym, rng))
        if best:
            out[asset] = [[d.isoformat(), round(c, 2)] for d, c in best]
    return out


def load_existing(path):
    rows = {}
    if path.exists():
        with path.open("r", encoding="utf-8", newline="") as f:
            for r in csv.DictReader(f):
                rows[r["date"]] = {k: r.get(k, "") for k in COLUMNS}
    return rows


def fmt(v, nd):
    return "" if v is None else ("%.*f" % (nd, v))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="out/cftc/btc_basis_daily.csv")
    args = ap.parse_args()
    path = Path(args.out)
    today = datetime.now(timezone.utc).date()  # 진행 중인 당일 봉은 제외

    print("fetch spot daily")
    spot_daily = {}
    for t, c in yahoo_chart_any(SPOT, ["3y", "2y", "1y"], "1d"):
        d = utc_date(t)
        if d < today:
            spot_daily[d] = c
    if not spot_daily:
        raise RuntimeError("현물 일봉이 비어 있음")

    print("fetch hourly basis")
    method = "hourly_matched"
    hourly = {}
    try:
        hourly = {d: v for d, v in hourly_basis().items() if d < today}
    except Exception as e:  # noqa: BLE001
        print("  hourly failed: %s" % e)
    fallback = {}
    if len(hourly) < 30:
        print("fallback: daily close basis")
        method = "daily_close"
        fallback = {d: v for d, v in daily_close_basis(spot_daily).items() if d < today}

    rows = load_existing(path)
    before = dict(rows)
    for d in sorted(spot_daily):
        key = d.isoformat()
        old = rows.get(key, {})
        row = {"date": key, "spot_close": fmt(spot_daily[d], 2),
               "basis_pct": old.get("basis_pct", ""), "matched_hours": old.get("matched_hours", ""),
               "dte": str(days_to_expiry(d)), "basis_ann_pct": old.get("basis_ann_pct", ""),
               "method": old.get("method", "")}
        basis, hours, m = None, None, None
        if d in hourly:
            basis, hours = hourly[d]
            m = "hourly_matched"
        elif d in fallback and old.get("method") != "hourly_matched":  # 더 좋은 기존 값은 덮지 않음
            basis, m = fallback[d], "daily_close"
        if basis is not None:
            dte = days_to_expiry(d)
            row["basis_pct"] = fmt(basis, 4)
            row["matched_hours"] = "" if hours is None else str(hours)
            row["basis_ann_pct"] = fmt(basis / dte * 365, 2) if dte >= MIN_DTE_FOR_ANNUAL else ""
            row["method"] = m
        rows[key] = row

    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=COLUMNS, lineterminator="\n")
        w.writeheader()
        for k in sorted(rows):
            w.writerow(rows[k])

    print("fetch price history")
    try:
        prices = fetch_price_history(today)
        if prices:
            with (path.parent / "price_history.json").open("w", encoding="utf-8", newline="\n") as f:
                json.dump(prices, f, separators=(",", ":"))
                f.write("\n")
    except Exception as e:  # noqa: BLE001 - 가격 이력 실패는 베이시스 결과에 영향 주지 않음
        print("  price history failed: %s" % e)

    with_basis = [r for r in rows.values() if r["basis_pct"] != ""]
    changed = sum(1 for k, v in rows.items() if before.get(k) != v)
    print("method: %s | rows: %d -> %d (신규/수정 %d) | 베이시스 있는 날: %d (%s ~ %s)"
          % (method, len(before), len(rows), changed, len(with_basis),
             min(r["date"] for r in with_basis) if with_basis else "-",
             max(r["date"] for r in with_basis) if with_basis else "-"))
    for k in sorted(rows)[-3:]:
        r = rows[k]
        print("  %s spot %s basis %s%% ann %s%% dte %s (%s)"
              % (r["date"], r["spot_close"], r["basis_pct"], r["basis_ann_pct"], r["dte"], r["method"]))


if __name__ == "__main__":
    try:
        main()
    except Exception as e:  # noqa: BLE001
        print("ERROR: %s" % e)
        sys.exit(1)
