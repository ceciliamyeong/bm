# -*- coding: utf-8 -*-
"""
BM Institutional Positioning - 현물 ETF 플로우 x CME 선물 포지션 교차 분석

- 입력 1: out/cftc/tff_history.csv      (fetch_cftc_tff.py 출력, BTC 표준 계약 133741 사용)
- 입력 2: data/etf_btc_history.json     (기존 ETF 파일, 읽기 전용 - 절대 수정하지 않음)
- 입력 3: out/cftc/btc_basis_daily.csv  (fetch_btc_basis.py 출력, 선택 - 없으면 베이시스·수익률 항목은 비움)
- 출력  : out/cftc/etf_cross.json

각 CFTC 집계 구간(직전 집계일 초과 ~ 이번 집계일 이하)의 ETF 순유입을 합산하고,
같은 구간의 레버리지 펀드 숏 증감과 묶어 4분면으로 분류한다.
베이시스 파일이 있으면 구간별 베이시스 변화와 구간 종료 후 현물 수익률(7·14·30일)을 붙인다.
네트워크 호출 없음(--etf 에 URL을 줄 때만 예외). 입력이 같으면 출력도 같다.

실행 (레포 루트에서):
    python scripts/cross_etf_tff.py
로컬에 ETF 파일이 없을 때 (Windows cmd):
    python cross_etf_tff.py --etf https://raw.githubusercontent.com/ceciliamyeong/bm/main/data/etf_btc_history.json
"""
import argparse
import csv
import json
import sys
import urllib.request
from datetime import date, timedelta
from statistics import median
from pathlib import Path

BTC_MAIN_CODE = "133741"

# 중립(분류 보류) 기준 - 필요하면 여기만 조정
ETF_FLAT_USD = 50_000_000   # 구간 순유입 절대값이 이보다 작으면 중립
SHORT_FLAT_PCT = 1.0        # 숏 증감이 직전 숏의 이 비율(%) 미만이면 중립
BASIS_FLAT_PP = 0.5         # 연율 베이시스 변화가 이 값(%p) 미만이면 FLAT
FWD_DAYS = (7, 14, 30)      # 구간 종료일 이후 현물 수익률 계산 기간

QUADRANTS = {
    "IN_SHORT_UP": "순유입 + 숏 증가 (현·선물 차익거래 확대 신호 후보)",
    "IN_SHORT_DOWN": "순유입 + 숏 감소 (방향성 매수 강화 신호 후보)",
    "OUT_SHORT_DOWN": "순유출 + 숏 감소 (차익거래 청산 신호 후보)",
    "OUT_SHORT_UP": "순유출 + 숏 증가 (하락 위험 회피 수요 신호 후보)",
    "NEUTRAL": "중립 (ETF 플로우 또는 숏 증감이 기준 미만)",
}


def load_tff(path):
    rows = []
    with Path(path).open("r", encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            if r["code"] != BTC_MAIN_CODE:
                continue
            row = {"date": r["date"]}
            for k in ("open_interest", "lf_long", "lf_short", "lf_net", "am_long", "am_short", "am_net"):
                row[k] = int(r[k]) if r.get(k) not in (None, "") else None
            rows.append(row)
    rows.sort(key=lambda r: r["date"])
    return rows


def load_etf(src):
    if str(src).startswith("http"):
        req = urllib.request.Request(src, headers={"User-Agent": "Mozilla/5.0 (BlockmediaMarketLab)"})
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = json.loads(resp.read().decode("utf-8"))
    else:
        with Path(src).open("r", encoding="utf-8") as f:
            raw = json.load(f)
    data = raw["data"] if isinstance(raw, dict) else raw
    flows = {}
    for r in data:
        v = r.get("totalNetInflow")
        if r.get("date") and v is not None:
            flows[r["date"][:10]] = float(v)
    return flows


def load_basis(path):
    """{date: {"spot": float|None, "ann": float|None}} - 파일이 없으면 빈 dict"""
    p = Path(path)
    out = {}
    if not p.exists():
        return out
    with p.open("r", encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            out[r["date"]] = {
                "spot": float(r["spot_close"]) if r.get("spot_close") else None,
                "ann": float(r["basis_ann_pct"]) if r.get("basis_ann_pct") else None,
            }
    return out


def basis_avg(basis, end, days=7):
    """end 포함 직전 days일의 연율 베이시스 평균 (관측 3일 미만이면 None)"""
    e = date.fromisoformat(end)
    vals = []
    for i in range(days):
        b = basis.get((e - timedelta(days=i)).isoformat())
        if b and b["ann"] is not None:
            vals.append(b["ann"])
    return round(sum(vals) / len(vals), 2) if len(vals) >= 3 else None


def enrich(w, basis):
    """구간에 베이시스 변화와 종료일 이후 현물 수익률을 붙인다."""
    b0, b1 = basis_avg(basis, w["start"]), basis_avg(basis, w["end"])
    w["basis_ann_7d_start"], w["basis_ann_7d_end"] = b0, b1
    if b0 is None or b1 is None:
        w["basis_ann_chg_pp"], w["basis_direction"] = None, None
    else:
        c = round(b1 - b0, 2)
        w["basis_ann_chg_pp"] = c
        w["basis_direction"] = "FLAT" if abs(c) < BASIS_FLAT_PP else ("UP" if c > 0 else "DOWN")
    end = date.fromisoformat(w["end"])
    s0 = (basis.get(w["end"]) or {}).get("spot")
    w["spot_end"] = s0
    for n in FWD_DAYS:
        s1 = (basis.get((end + timedelta(days=n)).isoformat()) or {}).get("spot")
        w["fwd_ret_%dd_pct" % n] = round((s1 / s0 - 1) * 100, 2) if s0 and s1 else None


def quadrant_stats(windows):
    out = {}
    for q in QUADRANTS:
        ws = [w for w in windows if w["quadrant"] == q]
        st = {"n": len(ws)}
        for n in FWD_DAYS:
            vals = [w["fwd_ret_%dd_pct" % n] for w in ws if w.get("fwd_ret_%dd_pct" % n) is not None]
            st["fwd_%dd" % n] = {
                "n": len(vals),
                "median_pct": round(median(vals), 2) if vals else None,
                "mean_pct": round(sum(vals) / len(vals), 2) if vals else None,
                "positive_share_pct": round(sum(1 for v in vals if v > 0) / len(vals) * 100, 1) if vals else None,
            }
        dirs = [w.get("basis_direction") for w in ws if w.get("basis_direction")]
        st["basis_direction_counts"] = {d: dirs.count(d) for d in ("UP", "DOWN", "FLAT")}
        out[q] = st
    return out


def classify(etf_sum, short_chg, prev_short):
    if abs(etf_sum) < ETF_FLAT_USD:
        return "NEUTRAL"
    if not prev_short or abs(short_chg) / prev_short * 100 < SHORT_FLAT_PCT:
        return "NEUTRAL"
    if etf_sum > 0:
        return "IN_SHORT_UP" if short_chg > 0 else "IN_SHORT_DOWN"
    return "OUT_SHORT_UP" if short_chg > 0 else "OUT_SHORT_DOWN"


def chg(cur, prev, k):
    a, b = cur.get(k), prev.get(k)
    return (a - b) if a is not None and b is not None else None


def build(tff, flows, basis=None):
    basis = basis or {}
    if not flows:
        raise RuntimeError("ETF 데이터가 비어 있음")
    etf_dates = sorted(flows)
    etf_first, etf_last = etf_dates[0], etf_dates[-1]
    windows = []
    for prev, cur in zip(tff, tff[1:]):
        # ETF 이력이 구간 전체를 덮을 때만 계산 (ETF 파일이 늦으면 다음 실행에서 채워짐)
        if prev["date"] < etf_first or cur["date"] > etf_last:
            continue
        short_chg = chg(cur, prev, "lf_short")
        if short_chg is None:
            continue
        days = [d for d in etf_dates if prev["date"] < d <= cur["date"]]
        if not days:
            continue
        etf_sum = sum(flows[d] for d in days)
        q = classify(etf_sum, short_chg, prev["lf_short"])
        windows.append({
            "start": prev["date"], "end": cur["date"],
            "days": (date.fromisoformat(cur["date"]) - date.fromisoformat(prev["date"])).days,
            "etf_trading_days": len(days),
            "etf_net_inflow_usd": round(etf_sum, 2),
            "lf_short": cur["lf_short"], "lf_short_chg": short_chg,
            "lf_short_chg_pct": round(short_chg / prev["lf_short"] * 100, 2) if prev["lf_short"] else None,
            "lf_long_chg": chg(cur, prev, "lf_long"),
            "lf_net_chg": chg(cur, prev, "lf_net"),
            "am_net_chg": chg(cur, prev, "am_net"),
            "open_interest_chg": chg(cur, prev, "open_interest"),
            "quadrant": q,
        })

    for w in windows:
        enrich(w, basis)

    counts = {k: 0 for k in QUADRANTS}
    for w in windows:
        counts[w["quadrant"]] += 1

    def streak(pred):
        n = 0
        for w in reversed(windows):
            if not pred(w):
                break
            n += 1
        return n

    latest = windows[-1] if windows else None
    summary = {
        "latest_window": latest,
        "same_quadrant_streak": streak(lambda w: w["quadrant"] == latest["quadrant"]) if latest else 0,
        "etf_outflow_streak": streak(lambda w: w["etf_net_inflow_usd"] < 0),
        "etf_inflow_streak": streak(lambda w: w["etf_net_inflow_usd"] > 0),
        "lf_short_up_streak": streak(lambda w: w["lf_short_chg"] > 0),
        "lf_short_down_streak": streak(lambda w: w["lf_short_chg"] < 0),
        "quadrant_counts": counts,
        "quadrant_stats": quadrant_stats(windows),
    }
    return {
        "source": "CFTC TFF Futures Only (BTC CME 133741) x US spot BTC ETF net inflow",
        "note": "구간 = 직전 집계일 초과 ~ 이번 집계일 이하. 2026-12-14부터 주 2회 공시라 구간 길이(days)가 7일/2일로 섞임. "
                "4분면은 동시 발생을 보여줄 뿐 인과·거래 주체 연결은 아님. "
                "베이시스는 야후 BTC=F/BTC-USD 기반 근사치(연율, 7일 평균). "
                "fwd_ret은 집계일 기준이며 실제 공시는 그보다 2~3일 늦음. 표본이 작은 분면의 통계는 참고용",
        "thresholds": {"etf_flat_usd": ETF_FLAT_USD, "short_flat_pct": SHORT_FLAT_PCT,
                       "basis_flat_pp": BASIS_FLAT_PP},
        "has_basis": bool(basis),
        "quadrant_labels": QUADRANTS,
        "coverage": {"etf_first": etf_first, "etf_last": etf_last,
                     "windows": len(windows),
                     "first_window_end": windows[0]["end"] if windows else None,
                     "last_window_end": windows[-1]["end"] if windows else None},
        "summary": summary,
        "windows": windows,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tff", default="out/cftc/tff_history.csv")
    ap.add_argument("--etf", default="data/etf_btc_history.json", help="파일 경로 또는 URL")
    ap.add_argument("--basis", default="out/cftc/btc_basis_daily.csv", help="없으면 베이시스 항목 생략")
    ap.add_argument("--out", default="out/cftc/etf_cross.json")
    args = ap.parse_args()

    tff = load_tff(args.tff)
    if len(tff) < 2:
        raise RuntimeError("TFF 이력이 부족함: %s" % args.tff)
    basis = load_basis(args.basis)
    if not basis:
        print("베이시스 파일 없음 -> 베이시스·수익률 항목은 비움 (%s)" % args.basis)
    result = build(tff, load_etf(args.etf), basis)

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", encoding="utf-8", newline="\n") as f:
        json.dump(result, f, ensure_ascii=False, indent=2)
        f.write("\n")

    s = result["summary"]
    print("windows: %d (%s ~ %s)" % (result["coverage"]["windows"],
                                     result["coverage"]["first_window_end"], result["coverage"]["last_window_end"]))
    if s["latest_window"]:
        w = s["latest_window"]
        print("latest: %s -> %s | ETF %+.1f M USD | LF short %+d | %s"
              % (w["start"], w["end"], w["etf_net_inflow_usd"] / 1e6, w["lf_short_chg"], w["quadrant"]))
        if w.get("basis_ann_chg_pp") is not None:
            print("        basis(ann, 7d avg) %.2f%% -> %.2f%% (%+.2f%%p, %s)"
                  % (w["basis_ann_7d_start"], w["basis_ann_7d_end"], w["basis_ann_chg_pp"], w["basis_direction"]))
    print("counts:", s["quadrant_counts"])
    if result["has_basis"]:
        print("quadrant            n  basis UP/DOWN/FLAT   fwd7d med  fwd30d med  fwd30d +share")
        for q, st in s["quadrant_stats"].items():
            bd = st["basis_direction_counts"]
            f7, f30 = st["fwd_7d"], st["fwd_30d"]
            print("%-16s %4d  %3d / %3d / %3d      %9s  %10s  %12s"
                  % (q, st["n"], bd["UP"], bd["DOWN"], bd["FLAT"], f7["median_pct"], f30["median_pct"],
                     f30["positive_share_pct"]))


if __name__ == "__main__":
    try:
        main()
    except Exception as e:  # noqa: BLE001
        print("ERROR: %s" % e)
        sys.exit(1)
