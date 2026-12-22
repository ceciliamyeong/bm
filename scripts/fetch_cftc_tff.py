# -*- coding: utf-8 -*-
"""
BM Institutional Positioning - CFTC TFF(Traders in Financial Futures, Futures Only) 수집기

- 출처: CFTC Public Reporting (Socrata) 데이터셋 gpe5-46if, 인증 키 불필요
- 매 실행마다 대상 계약의 전체 이력을 받아 집계일 기준으로 upsert (백필·증분 겸용)
- 새 데이터가 없으면 출력 파일이 바뀌지 않음 -> 매일 돌려도 안전
- 수집 실패 시 기존 파일을 건드리지 않고 종료 코드 1

실행 (레포 루트에서):
    python scripts/fetch_cftc_tff.py
    python scripts\\fetch_cftc_tff.py            (Windows cmd)

출력:
    out/cftc/tff_history.csv   전체 시계열 (계약별 x 집계일)
    out/cftc/tff_latest.json   최신값 + 증감 + 백분위 (대시보드/기사용)
"""
import argparse
import bisect
import csv
import json
import os
import sys
import time
from datetime import date, timedelta
from pathlib import Path

import requests

API_URL = "https://publicreporting.cftc.gov/resource/gpe5-46if.json"

# 계약 코드는 CFTC API에서 조회해 확인한 값 (2026-12-22)
# unit = 1계약당 코인 수량 (CME 계약 명세)
MARKETS = [
    {"code": "133741", "asset": "BTC", "contract": "BITCOIN", "unit": 5.0, "main": True},
    {"code": "133742", "asset": "BTC", "contract": "MICRO BITCOIN", "unit": 0.1, "main": False},
    {"code": "146021", "asset": "ETH", "contract": "ETHER CASH SETTLED", "unit": 50.0, "main": True},
    {"code": "146022", "asset": "ETH", "contract": "MICRO ETHER", "unit": 0.1, "main": False},
]

# CSV 컬럼명 <- API 필드명
RAW_FIELDS = [
    ("open_interest", "open_interest_all"),
    ("dealer_long", "dealer_positions_long_all"),
    ("dealer_short", "dealer_positions_short_all"),
    ("dealer_spread", "dealer_positions_spread_all"),
    ("am_long", "asset_mgr_positions_long"),
    ("am_short", "asset_mgr_positions_short"),
    ("am_spread", "asset_mgr_positions_spread"),
    ("lf_long", "lev_money_positions_long"),
    ("lf_short", "lev_money_positions_short"),
    ("lf_spread", "lev_money_positions_spread"),
    ("other_long", "other_rept_positions_long"),
    ("other_short", "other_rept_positions_short"),
    ("other_spread", "other_rept_positions_spread"),
    ("nonrept_long", "nonrept_positions_long_all"),
    ("nonrept_short", "nonrept_positions_short_all"),
    ("traders_total", "traders_tot_all"),
]
NET_GROUPS = ["dealer", "am", "lf", "other", "nonrept"]  # am=자산운용사, lf=레버리지 펀드

CSV_COLUMNS = (
    ["date", "code", "asset", "contract", "unit"]
    + [c for c, _ in RAW_FIELDS]
    + [g + "_net" for g in NET_GROUPS]
    + ["am_net_pct_oi", "lf_net_pct_oi"]
)

HEADERS = {"User-Agent": "Mozilla/5.0 (BlockmediaMarketLab; data@blockmedia.co.kr)", "Accept": "application/json"}


def to_int(v):
    """API는 숫자를 문자열로 주고, 값이 없으면 키 자체가 빠진다."""
    if v is None or v == "":
        return None
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return None


def fetch_market(code, retries=3):
    params = {
        "cftc_contract_market_code": code,
        "$order": "report_date_as_yyyy_mm_dd ASC",
        "$limit": 50000,
    }
    headers = dict(HEADERS)
    token = os.environ.get("SOCRATA_APP_TOKEN")  # 선택 사항
    if token:
        headers["X-App-Token"] = token
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            r = requests.get(API_URL, params=params, headers=headers, timeout=30)
            r.raise_for_status()
            data = r.json()
            if not isinstance(data, list):
                raise ValueError("unexpected response: %s" % str(data)[:200])
            return data
        except Exception as e:  # noqa: BLE001
            last_err = e
            print("  [retry %d/%d] %s: %s" % (attempt, retries, code, e))
            time.sleep(5 * attempt)
    raise RuntimeError("fetch failed for %s: %s" % (code, last_err))


def build_row(rec, m):
    d = (rec.get("report_date_as_yyyy_mm_dd") or "")[:10]
    if len(d) != 10:
        return None
    row = {"date": d, "code": m["code"], "asset": m["asset"], "contract": m["contract"], "unit": m["unit"]}
    for col, api in RAW_FIELDS:
        row[col] = to_int(rec.get(api))
    for g in NET_GROUPS:
        lo, sh = row.get(g + "_long"), row.get(g + "_short")
        row[g + "_net"] = (lo - sh) if lo is not None and sh is not None else None
    oi = row["open_interest"]
    for g in ("am", "lf"):
        net = row[g + "_net"]
        row[g + "_net_pct_oi"] = round(net / oi * 100, 2) if net is not None and oi else None
    return row


def load_existing(path):
    rows = {}
    if not path.exists():
        return rows
    with path.open("r", encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            row = {}
            for k in CSV_COLUMNS:
                v = r.get(k, "")
                if k in ("date", "code", "asset", "contract"):
                    row[k] = v
                elif v == "":
                    row[k] = None
                elif k in ("unit", "am_net_pct_oi", "lf_net_pct_oi"):
                    row[k] = float(v)
                else:
                    row[k] = int(v)
            rows[(row["code"], row["date"])] = row
    return rows


def write_csv(path, rows):
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=CSV_COLUMNS, lineterminator="\n")
        w.writeheader()
        for r in rows:
            w.writerow({k: ("" if r.get(k) is None else r[k]) for k in CSV_COLUMNS})


def d2(s):
    return date.fromisoformat(s)


def nearest_ref(series, target, tol_days=3):
    """target 날짜에 가장 가까운 레코드 (허용 오차 밖이면 None).
    주 1회(화) -> 주 2회(월·수) 전환 구간에서도 '약 1주 전'을 일관되게 잡기 위함."""
    best = None
    for r in series:
        gap = abs((d2(r["date"]) - target).days)
        if gap <= tol_days and (best is None or gap < best[0]):
            best = (gap, r)
    return best[1] if best else None


def diff(cur, ref, keys):
    if ref is None:
        return None
    out = {"ref_date": ref["date"], "days": (d2(cur["date"]) - d2(ref["date"])).days}
    for k in keys:
        a, b = cur.get(k), ref.get(k)
        out[k] = round(a - b, 2) if a is not None and b is not None else None
    return out


def percentile(series, key, cur, years):
    """최근 N년 구간에서 현재값 이하인 관측치 비율(%). 구간 데이터가 부족하면 None."""
    end = d2(cur["date"])
    start = end - timedelta(days=int(365.25 * years))
    if d2(series[0]["date"]) > start + timedelta(days=30):
        return None  # 이력이 해당 기간을 못 채움
    vals = sorted(r[key] for r in series if r.get(key) is not None and start <= d2(r["date"]) <= end)
    if len(vals) < 20 or cur.get(key) is None:
        return None
    return round(bisect.bisect_right(vals, cur[key]) / len(vals) * 100, 1)


def summarize(by_code):
    change_keys = ["open_interest", "am_long", "am_short", "am_net", "lf_long", "lf_short", "lf_net",
                   "dealer_net", "other_net", "nonrept_net", "am_net_pct_oi", "lf_net_pct_oi"]
    markets, assets = {}, {}
    for m in MARKETS:
        series = by_code.get(m["code"]) or []
        if not series:
            continue
        cur = series[-1]
        prev = series[-2] if len(series) > 1 else None
        ref7 = nearest_ref(series[:-1], d2(cur["date"]) - timedelta(days=7))
        markets[m["code"]] = {
            "asset": m["asset"], "contract": m["contract"], "unit": m["unit"], "main": m["main"],
            "first_date": series[0]["date"], "records": len(series),
            "latest": cur,
            "chg_prev": diff(cur, prev, change_keys),   # 직전 공시 대비 (간격 일수는 days 참고)
            "chg_7d": diff(cur, ref7, change_keys),     # 약 1주 전 대비 (비교 가능한 기준)
            "percentile": {
                k: {"1y": percentile(series, k, cur, 1), "3y": percentile(series, k, cur, 3),
                    "5y": percentile(series, k, cur, 5)}
                for k in ("am_net_pct_oi", "lf_net_pct_oi")
            },
        }
    # 자산별 코인 환산 합산 (표준 + 마이크로, 같은 집계일끼리만)
    for asset in sorted({m["asset"] for m in MARKETS}):
        ms = [m for m in MARKETS if m["asset"] == asset and m["code"] in markets]
        main = next((m for m in ms if m["main"]), None)
        if not main:
            continue
        d = markets[main["code"]]["latest"]["date"]
        tot = {"date": d, "contracts_included": []}
        for k in ("open_interest", "am_net", "lf_net", "dealer_net", "other_net", "nonrept_net"):
            tot[k + "_coins"] = 0.0
        for m in ms:
            row = markets[m["code"]]["latest"]
            if row["date"] != d:
                continue
            tot["contracts_included"].append(m["contract"])
            for k in ("open_interest", "am_net", "lf_net", "dealer_net", "other_net", "nonrept_net"):
                if row.get(k) is not None:
                    tot[k + "_coins"] += row[k] * m["unit"]
        for k in list(tot):
            if k.endswith("_coins"):
                tot[k] = round(tot[k], 1)
        assets[asset] = tot
    latest_date = max(v["latest"]["date"] for v in markets.values()) if markets else None
    return {
        "source": "CFTC Traders in Financial Futures (Futures Only), dataset gpe5-46if",
        "unit_note": "포지션 단위는 계약. *_coins는 계약수 x 계약단위(코인) 환산",
        "latest_report_date": latest_date,
        "markets": markets,
        "assets": assets,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="out/cftc", help="출력 폴더 (기본: out/cftc)")
    args = ap.parse_args()
    out_dir = Path(args.out)
    csv_path = out_dir / "tff_history.csv"
    json_path = out_dir / "tff_latest.json"

    rows = load_existing(csv_path)
    before = len(rows)
    before_snapshot = dict(rows)

    for m in MARKETS:
        print("fetch %s (%s)" % (m["contract"], m["code"]))
        recs = fetch_market(m["code"])  # 실패 시 예외 -> 파일 미변경 상태로 종료
        if m["main"] and not recs:
            raise RuntimeError("no data for main contract %s" % m["code"])
        n = 0
        for rec in recs:
            row = build_row(rec, m)
            if row and row["open_interest"] is not None:
                rows[(row["code"], row["date"])] = row
                n += 1
        print("  %d records" % n)

    ordered = sorted(rows.values(), key=lambda r: (r["date"], r["code"]))
    by_code = {}
    for r in ordered:
        by_code.setdefault(r["code"], []).append(r)

    out_dir.mkdir(parents=True, exist_ok=True)
    write_csv(csv_path, ordered)
    summary = summarize(by_code)
    with json_path.open("w", encoding="utf-8", newline="\n") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2)
        f.write("\n")

    changed = sum(1 for k, v in rows.items() if before_snapshot.get(k) != v)
    print("rows: %d -> %d (신규/수정 %d), latest report date: %s"
          % (before, len(rows), changed, summary["latest_report_date"]))


if __name__ == "__main__":
    try:
        main()
    except Exception as e:  # noqa: BLE001
        print("ERROR: %s" % e)
        sys.exit(1)
