#!/usr/bin/env python3
"""
국토교통부 실거래가 Open API 통합 수집기 (富차트 전용 · 6개 API 전체 지원)
- 환경변수 MOLIT_API_KEY (공공데이터포털 일반 인증키 1개로 6개 API 전부 호출)
- 수집 대상:
  1) 아파트 매매 (구별 + 법정동별 월평균/중앙값/건수)
  2) 아파트 전월세 (구별 전세 보증금 → 실제 전세가율 계산)
  3) 오피스텔 매매 / 전월세
  4) 연립다세대(빌라) 매매 / 전월세
- 출력: data/molit_seoul_live.json (index.html 자동 로드)

사용 예시:
  export MOLIT_API_KEY="발급받은_인증키"
  python3 scripts/fetch_molit.py --mode daily
  python3 scripts/fetch_molit.py --mode backfill --start 202401 --end 202612
"""

import argparse
import datetime
import json
import os
import statistics
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path

SEOUL_LAWD_CD = {
    "종로구": "11110", "중구": "11140", "용산구": "11170", "성동구": "11200", "광진구": "11215",
    "동대문구": "11230", "중랑구": "11260", "성북구": "11290", "강북구": "11305", "도봉구": "11320",
    "노원구": "11350", "은평구": "11380", "서대문구": "11410", "마포구": "11440", "양천구": "11470",
    "강서구": "11500", "구로구": "11530", "금천구": "11545", "영등포구": "11560", "동작구": "11590",
    "관악구": "11620", "서초구": "11650", "강남구": "11680", "송파구": "11710", "강동구": "11740",
}

ENDPOINTS = {
    "apt_sale": "https://apis.data.go.kr/1613000/RTMSDataSvcAptTrade/getRTMSDataSvcAptTrade",
    "apt_rent": "https://apis.data.go.kr/1613000/RTMSDataSvcAptRent/getRTMSDataSvcAptRent",
    "offi_sale": "https://apis.data.go.kr/1613000/RTMSDataSvcOffiTrade/getRTMSDataSvcOffiTrade",
    "offi_rent": "https://apis.data.go.kr/1613000/RTMSDataSvcOffiRent/getRTMSDataSvcOffiRent",
    "villa_sale": "https://apis.data.go.kr/1613000/RTMSDataSvcRHTrade/getRTMSDataSvcRHTrade",
    "villa_rent": "https://apis.data.go.kr/1613000/RTMSDataSvcRHRent/getRTMSDataSvcRHRent",
}


def iter_ym(start_ym: str, end_ym: str):
    y, m = int(start_ym[:4]), int(start_ym[4:6])
    ey, em = int(end_ym[:4]), int(end_ym[4:6])
    while (y, m) <= (ey, em):
        yield f"{y:04d}{m:02d}"
        m += 1
        if m > 12:
            y += 1
            m = 1


def fetch_items(endpoint: str, api_key: str, lawd_cd: str, deal_ymd: str, rent_only_jeonse: bool = False) -> list[dict]:
    key_param = api_key if "%" in api_key else urllib.parse.quote(api_key, safe="")
    url = (
        f"{endpoint}?serviceKey={key_param}"
        f"&LAWD_CD={lawd_cd}&DEAL_YMD={deal_ymd}&pageNo=1&numOfRows=9999"
    )
    req = urllib.request.Request(url, headers={"User-Agent": "BooChart-MOLIT-Fetcher/2.0"})
    with urllib.request.urlopen(req, timeout=20) as resp:
        raw = resp.read()
    root = ET.fromstring(raw)
    code = (root.findtext(".//resultCode") or "").strip()
    if code not in ("00", "000", ""):
        msg = (root.findtext(".//resultMsg") or "Unknown API error").strip()
        raise RuntimeError(f"MOLIT API Error ({code}): {msg}")
    items = []
    for item in root.findall(".//item"):
        cancel = (item.findtext("cdealType") or "").strip()
        if cancel:
            continue
        if rent_only_jeonse:
            mrent = (item.findtext("monthlyRent") or "0").replace(",", "").strip()
            if mrent.isdigit() and int(mrent) > 0:
                continue  # 월세 제외, 순수 전세만 집계
        amt_str = (item.findtext("dealAmount") or item.findtext("deposit") or "").replace(",", "").strip()
        area_str = (item.findtext("excluUseAr") or "").replace(",", "").strip()
        dong = (item.findtext("umdNm") or "").strip()
        if amt_str.isdigit():
            val = int(amt_str)
            try:
                area = float(area_str) if area_str else 84.0
            except ValueError:
                area = 84.0
            # 전용면적 84㎡(국평) 기준 환산 — 소형/대형 평형 섞임에 따른 -69% 왜곡 원천 차단
            if val > 0 and area >= 12.0:
                norm84 = int(round(val * (84.0 / area)))
                items.append({"price": norm84, "dong": dong})
    return items


def load_existing(out_path: Path) -> dict:
    if out_path.exists():
        try:
            data = json.loads(out_path.read_text(encoding="utf-8"))
            data.setdefault("dongs", {})
            data.setdefault("byType", {})
            return data
        except Exception:
            pass
    return {
        "source": "국토교통부 실거래가 공개시스템 Open API (6종 원본 자동 집계)",
        "months": [],
        "monthly": {gu: {"p": [], "q": [], "c": []} for gu in SEOUL_LAWD_CD},
        "dongs": {},
        "byType": {},
    }


def upsert_apt_sale(store: dict, ym_dash: str, gu: str, items: list[dict]):
    months = store["months"]
    if ym_dash not in months:
        months.append(ym_dash)
        months.sort()
        idx = months.index(ym_dash)
        for g in SEOUL_LAWD_CD:
            m = store["monthly"].setdefault(g, {"p": [], "q": [], "c": []})
            for k, fill in (("p", None), ("q", None), ("c", 0)):
                while len(m[k]) < len(months) - 1:
                    m[k].append(fill)
                m[k].insert(idx, fill)
    idx = months.index(ym_dash)
    m = store["monthly"][gu]
    if items:
        prices = [x["price"] for x in items]
        m["p"][idx] = int(round(sum(prices) / len(prices)))
        m["q"][idx] = int(round(statistics.median(prices)))
        m["c"][idx] = len(prices)

        by_dong: dict[str, list[int]] = {}
        for x in items:
            if x["dong"]:
                by_dong.setdefault(x["dong"], []).append(x["price"])
        gu_dongs = store.setdefault("dongs", {}).setdefault(gu, {})
        for d_name, d_prices in by_dong.items():
            gu_dongs.setdefault(d_name, {})[ym_dash] = {
                "p": int(round(sum(d_prices) / len(d_prices))),
                "q": int(round(statistics.median(d_prices))),
                "c": len(d_prices),
            }
    else:
        m["p"][idx] = None
        m["q"][idx] = None
        m["c"][idx] = 0


def upsert_extra_type(store: dict, type_key: str, ym_dash: str, gu: str, items: list[dict]):
    if not items:
        return
    prices = [x["price"] for x in items]
    bt = store.setdefault("byType", {}).setdefault(type_key, {}).setdefault(gu, {})
    bt[ym_dash] = {
        "p": int(round(sum(prices) / len(prices))),
        "q": int(round(statistics.median(prices))),
        "c": len(prices),
    }


def main():
    parser = argparse.ArgumentParser(description="국토부 서울 25개구 6종 실거래가 수집기")
    parser.add_argument("--mode", choices=["daily", "backfill"], default="daily")
    parser.add_argument("--start", default="202501", help="backfill 시작년월 (YYYYMM)")
    parser.add_argument("--end", default="", help="backfill 종료년월 (YYYYMM, 기본=당월)")
    parser.add_argument("--out", default="data/molit_seoul_live.json")
    args = parser.parse_args()

    api_key = os.environ.get("MOLIT_API_KEY", "").strip()
    if not api_key:
        raise SystemExit("환경변수 MOLIT_API_KEY가 설정되어 있지 않습니다.")

    kst_now = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=9)))
    end_ym = args.end or kst_now.strftime("%Y%m")
    if args.mode == "daily":
        prev = kst_now.replace(day=1) - datetime.timedelta(days=1)
        start_ym = prev.strftime("%Y%m")
    else:
        start_ym = args.start

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    store = load_existing(out_path)

    extra_jobs = [
        ("apt_jeonse", ENDPOINTS["apt_rent"], True),
        ("officetel", ENDPOINTS["offi_sale"], False),
        ("officetel_jeonse", ENDPOINTS["offi_rent"], True),
        ("villa", ENDPOINTS["villa_sale"], False),
        ("villa_jeonse", ENDPOINTS["villa_rent"], True),
    ]

    for ym in iter_ym(start_ym, end_ym):
        ym_dash = f"{ym[:4]}-{ym[4:6]}"
        for gu, lawd_cd in SEOUL_LAWD_CD.items():
            try:
                items = fetch_items(ENDPOINTS["apt_sale"], api_key, lawd_cd, ym, False)
                upsert_apt_sale(store, ym_dash, gu, items)
                print(f"[OK] {ym_dash} {gu} apt_sale: {len(items)}건")
            except Exception as e:
                print(f"[WARN] {ym_dash} {gu} apt_sale: {e}")
            time.sleep(0.08)

            for t_key, ep, j_only in extra_jobs:
                try:
                    ex_items = fetch_items(ep, api_key, lawd_cd, ym, j_only)
                    upsert_extra_type(store, t_key, ym_dash, gu, ex_items)
                except Exception as e:
                    print(f"[WARN] {ym_dash} {gu} {t_key}: {e}")
                time.sleep(0.06)

    store["normalized84"] = True
    store["generated"] = kst_now.strftime("%Y-%m-%d")
    store["updatedAtKst"] = kst_now.strftime("%Y-%m-%d %H:%M KST")
    out_path.write_text(json.dumps(store, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    print(f"저장 완료: {out_path} ({out_path.stat().st_size:,} bytes)")


if __name__ == "__main__":
    main()
