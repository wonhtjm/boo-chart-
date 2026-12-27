#!/usr/bin/env python3
"""
국토교통부 실거래가 Open API 통합 수집기 (富차트 v4 · 하이브리드 베스트)
- 환경변수 MOLIT_API_KEY (공공데이터포털 공통 인증키 1개로 6개 API 전부 호출)
- ① 아파트(매매·전월세 / 전체 50~115㎡ · 순수 33평 80~88㎡):
    동일 단지·동일 평형(±1.5㎡) 반복매매 지수(Repeat-Sales Chain-Linked Index) +
    소표본 동→구→서울 계층적 수축 보정(Empirical Bayes Shrinkage)으로 단지 구성 왜곡(±25% 톱니) 원천 제거
- ② 오피스텔·연립다세대(빌라):
    3개월 거래량 가중 이동평균 + 소표본 동 구 추세 혼합 보정 + 빌라 매매 신규 URL(RTMSDataSvcRHTrade2)
- ③ 2006-01까지 점진적 자동 백필:
    · 최초(v4 전환) 1회: 최근 14개월 구축 + backfillCursorYm 설정
    · 이후 매 실행(daily): 최신 3개월 갱신 + 과거 12개월(+경계 1개월 오버랩) 역순 자동 수집
    · 2006-01 도달 시 backfillComplete=True → 이후 최근 3개월 증분 갱신만 수행
- ④ 경량 튜플 포맷([p, c, r_bps] / [p, c, raw_p])으로 20년치 구·동별 12종 전체를 단일 JSON에 저장
"""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import datetime
import json
import math
import os
import re
import ssl
import statistics
import threading
import time
import urllib.error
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
    "villa_sale": "https://apis.data.go.kr/1613000/RTMSDataSvcRHTrade2/getRTMSDataSvcRHTrade2",
    "villa_rent": "https://apis.data.go.kr/1613000/RTMSDataSvcRHRent/getRTMSDataSvcRHRent",
}

APT_SERIES_KEYS = (
    "apt_sale", "apt_jeonse", "apt_wolse",
    "apt84_sale", "apt84_jeonse", "apt84_wolse",
)
SMOOTH_SERIES_KEYS = (
    "officetel", "officetel_jeonse", "officetel_wolse",
    "villa", "villa_jeonse", "villa_wolse",
)

BACKFILL_FLOOR_YM = "200601"
BACKFILL_CHUNK_MONTHS = 18  # 6시간 Actions 제한 안전 여유: 백필 18개월(450) + 경계 1개월(25) + 최신 2개월(50) = 525회/API
MAX_RUNTIME_MINUTES = 240  # 4시간 경과 시 완료된 월까지만 저장 후 정상 종료(부분 커밋 보장)
APT_AREA_MIN = 50.0
APT_AREA_MAX = 115.0
APT84_AREA_MIN = 80.0
APT84_AREA_MAX = 88.0

# 반복매매 이상치 및 수축 파라미터
RS_LOOKBACK_MONTHS = 12
RS_PAIR_MAX_MONTHLY_CHG = 0.12   # 개별 단지 월간 ±12% 초과 쌍은 특수거래/오기로 제외
RS_FINAL_MAX_MONTHLY_CHG = 0.08  # 최종 구/동 월간 변동률 하드캡 ±8%
RS_GU_SHRINK_K = 8.0             # 구 표본 수축 강도 (서울 평균 방향)
RS_DONG_SHRINK_K = 6.0           # 동 표본 수축 강도 (소속 구 방향)

FATAL_API_CODES = {"20", "22", "30", "31", "32"}
_disabled_endpoints: set[str] = set()
_disabled_lock = threading.Lock()


class MolitApiFatalError(RuntimeError):
    def __init__(self, code: str, msg: str):
        super().__init__(f"MOLIT API Error ({code}): {msg}")
        self.code = code


def iter_ym(start_ym: str, end_ym: str):
    y, m = int(start_ym[:4]), int(start_ym[4:6])
    ey, em = int(end_ym[:4]), int(end_ym[4:6])
    while (y, m) <= (ey, em):
        yield f"{y:04d}{m:02d}"
        m += 1
        if m > 12:
            y += 1
            m = 1


def shift_ym_yyyymm(ym: str, delta_months: int) -> str:
    y, m = int(ym[:4]), int(ym[4:6])
    total = y * 12 + (m - 1) + delta_months
    ny, nm = divmod(total, 12)
    return f"{ny:04d}{nm + 1:02d}"


def ym_to_int(ym_dash: str) -> int:
    y, m = ym_dash.split("-")
    return int(y) * 12 + (int(m) - 1)


def int_to_ym(val: int) -> str:
    y, m = divmod(val, 12)
    return f"{y:04d}-{m + 1:02d}"


def _norm_complex_name(name: str, jibun: str) -> str:
    s = re.sub(r"\s+", "", (name or "").strip()).lower()
    if s:
        return s
    return f"jibun:{re.sub(r'[^0-9-]', '', (jibun or '').strip())}"


def _fetch_xml(endpoint: str, api_key: str, lawd_cd: str, deal_ymd: str) -> ET.Element:
    key_param = api_key if "%" in api_key else urllib.parse.quote(api_key, safe="")
    url = (
        f"{endpoint}?serviceKey={key_param}"
        f"&LAWD_CD={lawd_cd}&DEAL_YMD={deal_ymd}&pageNo=1&numOfRows=9999"
    )
    req = urllib.request.Request(url, headers={"User-Agent": "BooChart-MOLIT-Fetcher/4.0"})
    last_err = None
    for attempt in range(3):
        try:
            try:
                _resp_ctx = urllib.request.urlopen(req, timeout=15)
            except urllib.error.URLError as _ue:
                if isinstance(_ue.reason, ssl.SSLCertVerificationError) or "CERTIFICATE_VERIFY_FAILED" in str(_ue):
                    _resp_ctx = urllib.request.urlopen(req, timeout=15, context=ssl._create_unverified_context())
                else:
                    raise
            with _resp_ctx as resp:
                raw = resp.read()
            root = ET.fromstring(raw)
            code = (root.findtext(".//resultCode") or "").strip()
            if code not in ("00", "000", ""):
                msg = (root.findtext(".//resultMsg") or "Unknown API error").strip()
                if code in FATAL_API_CODES:
                    raise MolitApiFatalError(code, msg)
                raise RuntimeError(f"MOLIT API Error ({code}): {msg}")
            return root
        except MolitApiFatalError:
            raise
        except urllib.error.HTTPError as e:
            if e.code in (401, 403):
                raise MolitApiFatalError(str(e.code), f"HTTP {e.code} {e.reason}")
            last_err = e
            time.sleep(0.8 * (attempt + 1))
        except Exception as e:
            last_err = e
            time.sleep(0.8 * (attempt + 1))
    raise last_err


def _parse_area(area_str: str) -> float:
    try:
        return float(area_str) if area_str else 84.0
    except ValueError:
        return 84.0


def _pick_items(items: list[dict], prefer_apt_band: bool, strict_84: bool = False) -> list[dict]:
    if strict_84:
        return [x for x in items if APT84_AREA_MIN <= x["area"] <= APT84_AREA_MAX]
    if prefer_apt_band:
        band = [x for x in items if APT_AREA_MIN <= x["area"] <= APT_AREA_MAX]
        if band:
            return band
    return items


def fetch_sale_items(endpoint: str, api_key: str, lawd_cd: str, deal_ymd: str) -> list[dict]:
    root = _fetch_xml(endpoint, api_key, lawd_cd, deal_ymd)
    items = []
    for item in root.findall(".//item"):
        if (item.findtext("cdealType") or "").strip():
            continue
        amt_str = (item.findtext("dealAmount") or "").replace(",", "").strip()
        area = _parse_area((item.findtext("excluUseAr") or "").replace(",", "").strip())
        dong = (item.findtext("umdNm") or "").strip()
        cname = (
            item.findtext("aptNm")
            or item.findtext("offiNm")
            or item.findtext("mhouseNm")
            or ""
        ).strip()
        jibun = (item.findtext("jibun") or "").strip()
        day_str = (item.findtext("dealDay") or "15").strip()
        byr_str = (item.findtext("buildYear") or "0").strip()
        if amt_str.isdigit():
            val = int(amt_str)
            if val > 0 and area >= 12.0:
                norm84 = int(round(val * (84.0 / area)))
                area_bucket = int(round(area / 3.0) * 3)
                ukey = f"{dong}|{_norm_complex_name(cname, jibun)}|{area_bucket}"
                items.append({
                    "price": norm84,
                    "raw_price": val,
                    "area": area,
                    "dong": dong,
                    "cname": cname,
                    "day": int(day_str) if day_str.isdigit() else 15,
                    "built_year": int(byr_str) if byr_str.isdigit() else 0,
                    "ukey": ukey,
                })
    return items


def fetch_rent_items(endpoint: str, api_key: str, lawd_cd: str, deal_ymd: str) -> tuple[list[dict], list[dict]]:
    """단일 전월세 API 호출로 순수 전세(monthlyRent==0)와 월세(monthlyRent>0) 동시 분리 수집."""
    root = _fetch_xml(endpoint, api_key, lawd_cd, deal_ymd)
    jeonse_items = []
    wolse_items = []
    for item in root.findall(".//item"):
        if (item.findtext("cdealType") or "").strip():
            continue
        dep_str = (item.findtext("deposit") or "").replace(",", "").strip()
        mrent_str = (item.findtext("monthlyRent") or "0").replace(",", "").strip()
        area = _parse_area((item.findtext("excluUseAr") or "").replace(",", "").strip())
        dong = (item.findtext("umdNm") or "").strip()
        cname = (
            item.findtext("aptNm")
            or item.findtext("offiNm")
            or item.findtext("mhouseNm")
            or ""
        ).strip()
        jibun = (item.findtext("jibun") or "").strip()
        if area < 12.0:
            continue
        area_bucket = int(round(area / 3.0) * 3)
        ukey = f"{dong}|{_norm_complex_name(cname, jibun)}|{area_bucket}"
        mrent = int(mrent_str) if mrent_str.isdigit() else 0
        dep = int(dep_str) if dep_str.isdigit() else 0
        if mrent == 0 and dep > 0:
            norm84 = int(round(dep * (84.0 / area)))
            jeonse_items.append({"price": norm84, "area": area, "dong": dong, "ukey": ukey})
        elif mrent > 0:
            norm84_rent = int(round(mrent * (84.0 / area)))
            if norm84_rent > 0:
                wolse_items.append({"price": norm84_rent, "area": area, "dong": dong, "ukey": ukey})
    return jeonse_items, wolse_items


def fresh_store() -> dict:
    return {
        "source": "국토교통부 실거래가 Open API (v4 하이브리드 · 아파트 반복매매지수 · 오피/빌라 3개월 가중보정 · 2006 점진 백필)",
        "normalized84": True,
        "medianMode": True,
        "indexMethod": "repeat-sales-hybrid",
        "aptAreaBand": "50-115",
        "schemaVersion": 4,
        "backfillFloorYm": BACKFILL_FLOOR_YM,
        "backfillCursorYm": None,
        "backfillComplete": False,
        "months": [],
        "monthly": {gu: {"p": [], "q": [], "c": []} for gu in SEOUL_LAWD_CD},
        "byType": {},
        "dongsByType": {},
        "rsAnchors": {},
    }


def load_existing(out_path: Path) -> dict:
    if out_path.exists():
        try:
            data = json.loads(out_path.read_text(encoding="utf-8"))
            if data.get("schemaVersion", 0) < 4 or data.get("indexMethod") != "repeat-sales-hybrid":
                print("[INFO] v4(아파트 반복매매 지수 + 오피/빌라 3개월 가중보정) 전환 → 최근 14개월 기준 재구축을 시작합니다.")
                return fresh_store()
            data.setdefault("byType", {})
            data.setdefault("dongsByType", {})
            data.setdefault("rsAnchors", {})
            data.setdefault("backfillFloorYm", BACKFILL_FLOOR_YM)
            data.setdefault("backfillComplete", False)
            return data
        except Exception:
            pass
    return fresh_store()


def ensure_month_slot(store: dict, ym_dash: str) -> int:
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
    return months.index(ym_dash)


def _clamp(val: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, val))


def _weighted_median(pairs: list[tuple[float, float]]) -> float:
    """(value, weight) 리스트의 가중 중앙값."""
    valid = sorted([(v, w) for v, w in pairs if v and v > 0 and w > 0], key=lambda x: x[0])
    if not valid:
        return 0.0
    total_w = sum(w for _, w in valid)
    acc = 0.0
    for v, w in valid:
        acc += w
        if acc >= total_w * 0.5:
            return v
    return valid[-1][0]


def apply_repeat_sales_for_apt_series(
    store: dict,
    type_key: str,
    raw_by_ym_gu: dict[str, dict[str, list[dict]]],
    refresh_anchors: bool,
):
    """
    동일 단지·동일 평형 반복매매(Repeat-Sales) 월간 변동률을 계산하고,
    소표본 동→구→서울 수축(Empirical Bayes Shrinkage) 후 기준 앵커에서 양방향 체인 연결.
    """
    fetched_yms = sorted(raw_by_ym_gu.keys())
    if not fetched_yms:
        return

    # 1) 각 (gu, ym, ukey)별 중앙값 구축 (복수 거래가 있는 경우 중앙값으로 대표)
    unit_hist: dict[tuple[str, str], dict[int, float]] = {}  # (gu, ukey) -> {ym_int: median_price}
    raw_gu_med: dict[str, dict[str, tuple[int, int]]] = {}   # gu -> ym -> (med, cnt)
    raw_dong_med: dict[str, dict[str, dict[str, tuple[int, int]]]] = {}  # gu -> dong -> ym -> (med, cnt)

    for ym in fetched_yms:
        ym_i = ym_to_int(ym)
        for gu, items in raw_by_ym_gu[ym].items():
            if not items:
                continue
            prices = [x["price"] for x in items]
            raw_gu_med.setdefault(gu, {})[ym] = (int(round(statistics.median(prices))), len(prices))

            by_unit: dict[str, list[int]] = {}
            by_dong: dict[str, list[int]] = {}
            for x in items:
                by_unit.setdefault(x["ukey"], []).append(x["price"])
                if x["dong"]:
                    by_dong.setdefault(x["dong"], []).append(x["price"])

            for ukey, u_prices in by_unit.items():
                unit_hist.setdefault((gu, ukey), {})[ym_i] = float(statistics.median(u_prices))
            for dong, d_prices in by_dong.items():
                raw_dong_med.setdefault(gu, {}).setdefault(dong, {})[ym] = (
                    int(round(statistics.median(d_prices))),
                    len(d_prices),
                )

    # 2) 월별 반복매매 쌍(pair) 매칭 → 월간 기하 변동률 수집
    seoul_pairs: dict[str, list[float]] = {ym: [] for ym in fetched_yms}
    gu_pairs: dict[str, dict[str, list[float]]] = {}
    dong_pairs: dict[str, dict[str, dict[str, list[float]]]] = {}

    for ym in fetched_yms:
        ym_i = ym_to_int(ym)
        for gu, items in raw_by_ym_gu[ym].items():
            for x in items:
                hist = unit_hist.get((gu, x["ukey"]))
                if not hist:
                    continue
                # 직전 1~12개월 내 가장 최근 거래 탐색
                prev_price = None
                gap = 0
                for back in range(1, RS_LOOKBACK_MONTHS + 1):
                    p_prev = hist.get(ym_i - back)
                    if p_prev and p_prev > 0:
                        prev_price = p_prev
                        gap = back
                        break
                if prev_price is None or gap <= 0:
                    continue
                ratio = x["price"] / prev_price
                if ratio <= 0:
                    continue
                g_month = (ratio ** (1.0 / gap)) - 1.0
                if -RS_PAIR_MAX_MONTHLY_CHG <= g_month <= RS_PAIR_MAX_MONTHLY_CHG:
                    seoul_pairs[ym].append(g_month)
                    gu_pairs.setdefault(gu, {}).setdefault(ym, []).append(g_month)
                    if x["dong"]:
                        dong_pairs.setdefault(gu, {}).setdefault(x["dong"], {}).setdefault(ym, []).append(g_month)

    # 3) 계층적 수축(서울 -> 구 -> 동)으로 최종 월간 변동률(bps) 계산
    seoul_ret: dict[str, float] = {}
    for ym in fetched_yms:
        sp = seoul_pairs[ym]
        seoul_ret[ym] = _clamp(statistics.median(sp), -RS_FINAL_MAX_MONTHLY_CHG, RS_FINAL_MAX_MONTHLY_CHG) if sp else 0.0

    bt_type = store.setdefault("byType", {}).setdefault(type_key, {})
    dbt_type = store.setdefault("dongsByType", {}).setdefault(type_key, {})
    anchors_type = store.setdefault("rsAnchors", {}).setdefault(type_key, {"gu": {}, "dong": {}})

    # 구별 변동률 upsert (기존 저장된 다른 월의 r_bps는 보존!)
    gu_ret_map: dict[str, dict[str, float]] = {}  # gu -> ym -> float ret
    for gu in SEOUL_LAWD_CD:
        gu_ser = bt_type.setdefault(gu, {})
        # 기존 저장된 r_bps 로드
        existing_r: dict[str, float] = {}
        for ym, rec in gu_ser.items():
            if isinstance(rec, list) and len(rec) >= 3 and rec[2] is not None:
                existing_r[ym] = rec[2] / 10000.0

        # 이번에 수집된 월들의 r_bps 갱신 (단, 수집 윈도우 첫 달은 직전월 쌍이 없으므로 기존값 유지 또는 0)
        for idx_ym, ym in enumerate(fetched_yms):
            mc = raw_gu_med.get(gu, {}).get(ym)
            if not mc:
                continue
            raw_p, cnt = mc
            gp = gu_pairs.get(gu, {}).get(ym, [])
            if gp or (idx_ym > 0):
                n_g = len(gp)
                raw_r = statistics.median(gp) if gp else seoul_ret[ym]
                w_g = n_g / (n_g + RS_GU_SHRINK_K)
                shrunk_r = _clamp(w_g * raw_r + (1.0 - w_g) * seoul_ret[ym], -RS_FINAL_MAX_MONTHLY_CHG, RS_FINAL_MAX_MONTHLY_CHG)
                existing_r[ym] = shrunk_r
            elif ym not in existing_r:
                existing_r[ym] = 0.0
            r_bps = int(round(existing_r[ym] * 10000))
            gu_ser[ym] = [raw_p, cnt, r_bps]

        gu_ret_map[gu] = existing_r

        # 앵커 갱신 (초기 실행이거나 최신 월 갱신 시 최근 6개월 거래량 가중 중앙값으로 앵커 설정)
        gu_anchor = anchors_type["gu"].get(gu)
        if refresh_anchors or not gu_anchor:
            recent_candidates = [
                (ym, raw_gu_med[gu][ym][0], raw_gu_med[gu][ym][1])
                for ym in sorted(raw_gu_med.get(gu, {}).keys())
                if raw_gu_med[gu][ym][1] >= 3
            ]
            if not recent_candidates:
                recent_candidates = [
                    (ym, raw_gu_med[gu][ym][0], raw_gu_med[gu][ym][1])
                    for ym in sorted(raw_gu_med.get(gu, {}).keys())
                ]
            if recent_candidates:
                # 최신 불완전 당월(거래량 급감)을 피하기 위해 최근 6개 유효월 중 거래량 중앙값 이상인 최신월을 앵커 시점으로
                tail6 = recent_candidates[-6:]
                anchor_p = int(round(_weighted_median([(p, math.sqrt(c)) for _, p, c in tail6])))
                med_c = statistics.median([c for _, _, c in tail6])
                anchor_ym = tail6[-1][0]
                for ym_c, _, c_c in reversed(tail6):
                    if c_c >= med_c * 0.5:
                        anchor_ym = ym_c
                        break
                if anchor_p > 0:
                    gu_anchor = [anchor_ym, anchor_p]
                    anchors_type["gu"][gu] = gu_anchor

        # 구 시계열 전체를 앵커 기준 양방향 체인 연결
        if gu_anchor and gu_ser:
            a_ym, a_p = gu_anchor
            all_yms = sorted(set(gu_ser.keys()) | {a_ym})
            ym_min_i = ym_to_int(all_yms[0])
            ym_max_i = ym_to_int(all_yms[-1])
            a_i = ym_to_int(a_ym)
            chained: dict[int, float] = {a_i: float(a_p)}
            # Forward
            for t in range(a_i + 1, ym_max_i + 1):
                ym_t = int_to_ym(t)
                r = existing_r.get(ym_t, 0.0)
                chained[t] = chained[t - 1] * (1.0 + r)
            # Backward
            for t in range(a_i - 1, ym_min_i - 1, -1):
                ym_next = int_to_ym(t + 1)
                r_next = existing_r.get(ym_next, 0.0)
                denom = max(0.5, 1.0 + r_next)
                chained[t] = chained[t + 1] / denom

            for ym, rec in list(gu_ser.items()):
                ci = ym_to_int(ym)
                if ci in chained and rec[1] > 0:
                    cp = int(round(chained[ci]))
                    gu_ser[ym] = [cp, rec[1], rec[2]]

        # apt_sale이면 store["monthly"][gu]에도 체인 지수 가격(p) + 원본 중앙값(q) 동기화
        if type_key == "apt_sale":
            for ym, rec in gu_ser.items():
                mi = ensure_month_slot(store, ym)
                m = store["monthly"][gu]
                m["p"][mi] = rec[0]
                raw_q = raw_gu_med.get(gu, {}).get(ym, (None, 0))[0]
                if raw_q:
                    m["q"][mi] = raw_q
                elif m["q"][mi] is None:
                    m["q"][mi] = rec[0]
                m["c"][mi] = rec[1]

    # 4) 동별 변동률 수축(동 → 구) 및 양방향 체인 연결
    for gu in SEOUL_LAWD_CD:
        gu_dongs_ser = dbt_type.setdefault(gu, {})
        gu_r = gu_ret_map.get(gu, {})
        gu_anchor_p = anchors_type["gu"].get(gu, [None, None])[1]
        dong_anchors_gu = anchors_type["dong"].setdefault(gu, {})

        all_dong_names = set(gu_dongs_ser.keys()) | set(raw_dong_med.get(gu, {}).keys())
        for dong in all_dong_names:
            d_ser = gu_dongs_ser.setdefault(dong, {})
            existing_dr: dict[str, float] = {}
            for ym, rec in d_ser.items():
                if isinstance(rec, list) and len(rec) >= 3 and rec[2] is not None:
                    existing_dr[ym] = rec[2] / 10000.0

            d_raw_map = raw_dong_med.get(gu, {}).get(dong, {})
            for idx_ym, ym in enumerate(fetched_yms):
                mc = d_raw_map.get(ym)
                if not mc:
                    continue
                raw_p, cnt = mc
                dp = dong_pairs.get(gu, {}).get(dong, {}).get(ym, [])
                g_ret = gu_r.get(ym, 0.0)
                if dp or (idx_ym > 0):
                    n_d = len(dp)
                    raw_r = statistics.median(dp) if dp else g_ret
                    w_d = n_d / (n_d + RS_DONG_SHRINK_K)
                    shrunk_r = _clamp(w_d * raw_r + (1.0 - w_d) * g_ret, -RS_FINAL_MAX_MONTHLY_CHG, RS_FINAL_MAX_MONTHLY_CHG)
                    existing_dr[ym] = shrunk_r
                elif ym not in existing_dr:
                    existing_dr[ym] = g_ret
                r_bps = int(round(existing_dr[ym] * 10000))
                d_ser[ym] = [raw_p, cnt, r_bps]

            # 동 앵커 설정 (최근 6개월 거래량 가중 중앙값, 총 표본 < 8건이면 구 앵커와 수축 혼합)
            d_anchor = dong_anchors_gu.get(dong)
            if (refresh_anchors or not d_anchor) and d_raw_map:
                rc = [(ym, d_raw_map[ym][0], d_raw_map[ym][1]) for ym in sorted(d_raw_map.keys())][-6:]
                tot_c = sum(c for _, _, c in rc)
                raw_ap = _weighted_median([(p, math.sqrt(c)) for _, p, c in rc])
                if raw_ap > 0:
                    if gu_anchor_p and tot_c < 8:
                        w_lvl = tot_c / (tot_c + 4.0)
                        raw_ap = w_lvl * raw_ap + (1.0 - w_lvl) * gu_anchor_p
                    a_ym = rc[-1][0]
                    d_anchor = [a_ym, int(round(raw_ap))]
                    dong_anchors_gu[dong] = d_anchor

            if d_anchor and d_ser:
                a_ym, a_p = d_anchor
                all_yms = sorted(set(d_ser.keys()) | {a_ym})
                ym_min_i = ym_to_int(all_yms[0])
                ym_max_i = ym_to_int(all_yms[-1])
                a_i = ym_to_int(a_ym)
                chained: dict[int, float] = {a_i: float(a_p)}
                for t in range(a_i + 1, ym_max_i + 1):
                    ym_t = int_to_ym(t)
                    r = existing_dr.get(ym_t, gu_r.get(ym_t, 0.0))
                    chained[t] = chained[t - 1] * (1.0 + r)
                for t in range(a_i - 1, ym_min_i - 1, -1):
                    ym_next = int_to_ym(t + 1)
                    r_next = existing_dr.get(ym_next, gu_r.get(ym_next, 0.0))
                    denom = max(0.5, 1.0 + r_next)
                    chained[t] = chained[t + 1] / denom

                for ym, rec in list(d_ser.items()):
                    ci = ym_to_int(ym)
                    if ci in chained and rec[1] > 0:
                        d_ser[ym] = [int(round(chained[ci])), rec[1], rec[2]]


def upsert_and_smooth_non_apt(
    store: dict,
    type_key: str,
    raw_by_ym_gu: dict[str, dict[str, list[dict]]],
):
    """
    오피스텔·빌라: 원본 중앙값(raw_p)을 3번째 원소로 보존하면서
    3개월 거래량 가중 이동평균 + 소표본 동 구 추세 수축 보정을 재계산 (100% 멱등).
    """
    bt_type = store.setdefault("byType", {}).setdefault(type_key, {})
    dbt_type = store.setdefault("dongsByType", {}).setdefault(type_key, {})

    # 1) 이번 수집 월의 원본 중앙값 반영 ([raw_p, c, raw_p])
    for ym, gu_map in raw_by_ym_gu.items():
        for gu, items in gu_map.items():
            if not items:
                continue
            prices = [x["price"] for x in items]
            med = int(round(statistics.median(prices)))
            bt_type.setdefault(gu, {})[ym] = [med, len(prices), med]

            by_dong: dict[str, list[int]] = {}
            for x in items:
                if x["dong"]:
                    by_dong.setdefault(x["dong"], []).append(x["price"])
            g_dongs = dbt_type.setdefault(gu, {})
            for dong, d_prices in by_dong.items():
                d_med = int(round(statistics.median(d_prices)))
                g_dongs.setdefault(dong, {})[ym] = [d_med, len(d_prices), d_med]

    # 2) 구 단위 3개월 거래량 가중 스무딩 (rec[2] = raw_p 기준)
    def _smooth_series(ser: dict, gu_smooth_ref: dict | None = None):
        yms = sorted(ser.keys())
        if not yms:
            return
        raw_map: dict[int, tuple[float, int]] = {}
        for ym in yms:
            rec = ser[ym]
            raw_p = rec[2] if (isinstance(rec, list) and len(rec) >= 3 and rec[2]) else rec[0]
            cnt = rec[1] if isinstance(rec, list) else 0
            if raw_p and raw_p > 0 and cnt > 0:
                raw_map[ym_to_int(ym)] = (float(raw_p), cnt)

        prev_sm = None
        prev_ym = None
        for ym in yms:
            rec = ser[ym]
            yi = ym_to_int(ym)
            if yi not in raw_map:
                continue
            raw_p, cnt = raw_map[yi]
            # 3개월 윈도우 [t-2, t-1, t]
            win_weights = [(yi - 2, 0.25), (yi - 1, 0.35), (yi, 0.40)]
            num = 0.0
            den = 0.0
            c3 = 0
            for wi, bw in win_weights:
                if wi in raw_map:
                    rp, rc = raw_map[wi]
                    w = bw * math.sqrt(rc)
                    num += rp * w
                    den += w
                    c3 += rc
            sm = (num / den) if den > 0 else raw_p

            # 소표본 동(3개월 합산 < 8건)이면 직전월 대비 변동률을 구 변동률 쪽으로 수축
            if gu_smooth_ref is not None and prev_sm and prev_ym and c3 < 8:
                g_cur = gu_smooth_ref.get(ym)
                g_prv = gu_smooth_ref.get(prev_ym)
                if g_cur and g_prv and g_cur[0] > 0 and g_prv[0] > 0:
                    gu_chg = (g_cur[0] - g_prv[0]) / g_prv[0]
                    own_chg = (sm - prev_sm) / prev_sm
                    w_own = c3 / (c3 + 5.0)
                    blended_chg = _clamp(w_own * own_chg + (1.0 - w_own) * gu_chg, -0.10, 0.10)
                    sm = prev_sm * (1.0 + blended_chg)

            sm_int = int(round(sm))
            ser[ym] = [sm_int, cnt, int(round(raw_p))]
            prev_sm = float(sm_int)
            prev_ym = ym

    for gu, gu_ser in bt_type.items():
        _smooth_series(gu_ser, None)
        for dong, d_ser in dbt_type.get(gu, {}).items():
            _smooth_series(d_ser, gu_ser)


def _run_task(ep_name: str, api_key: str, lawd_cd: str, ym: str):
    with _disabled_lock:
        if ep_name in _disabled_endpoints:
            return ep_name, "skipped", None
    ep = ENDPOINTS[ep_name]
    try:
        if ep_name.endswith("_rent"):
            data = fetch_rent_items(ep, api_key, lawd_cd, ym)
        else:
            data = fetch_sale_items(ep, api_key, lawd_cd, ym)
        return ep_name, "ok", data
    except MolitApiFatalError as e:
        with _disabled_lock:
            if ep_name not in _disabled_endpoints:
                _disabled_endpoints.add(ep_name)
                print(f"[FATAL-SKIP] {ep_name} 중단 (이후 요청 생략): {e}")
        return ep_name, "fatal", str(e)
    except Exception as e:
        return ep_name, "warn", str(e)


def plan_target_months(store: dict, mode: str, end_ym: str, explicit_start: str) -> tuple[list[str], str | None, bool, bool]:
    """수집할 월 리스트, 다음 backfillCursorYm, backfillComplete, refresh_anchors 여부 반환."""
    if mode == "backfill":
        return list(iter_ym(explicit_start, end_ym)), store.get("backfillCursorYm"), bool(store.get("backfillComplete")), True

    existing_months = store.get("months", [])
    # 1) 최초 v4 구축: 최근 14개월 수집 + 커서를 그 직전 월로 설정
    if len(existing_months) < 14:
        start_ym = shift_ym_yyyymm(end_ym, -13)
        next_cursor = shift_ym_yyyymm(start_ym, -1)
        done = next_cursor < BACKFILL_FLOOR_YM
        print(f"[INFO] v4 초기 14개월 반복매매 구축: {start_ym} ~ {end_ym} (다음 백필 커서: {next_cursor})")
        return list(iter_ym(start_ym, end_ym)), (None if done else next_cursor), done, True

    # 2) 백필 중에는 최신 2개월(50회), 완료 후에는 최신 3개월(75회) 갱신
    recent_back = -1 if not store.get("backfillComplete") else -2
    recent_3m = list(iter_ym(shift_ym_yyyymm(end_ym, recent_back), end_ym))

    # 3) 2006-01까지 아직 미완료라면 1년(12개월) + 경계 1개월 오버랩 역순 자동 백필
    if not store.get("backfillComplete"):
        cursor = store.get("backfillCursorYm")
        if not cursor:
            oldest_ym = existing_months[0].replace("-", "")
            cursor = shift_ym_yyyymm(oldest_ym, -1)
        if cursor < BACKFILL_FLOOR_YM:
            print("[INFO] 2006-01까지 백필 완료 확인 → 최근 3개월 증분 모드로 전환합니다.")
            return recent_3m, None, True, True
        chunk_start = max(BACKFILL_FLOOR_YM, shift_ym_yyyymm(cursor, -(BACKFILL_CHUNK_MONTHS - 1)))
        overlap_end = min(end_ym, shift_ym_yyyymm(cursor, 1))
        hist_months = list(iter_ym(chunk_start, overlap_end))
        next_cursor = shift_ym_yyyymm(chunk_start, -1)
        done = next_cursor < BACKFILL_FLOOR_YM
        print(f"[INFO] 일일 갱신({recent_3m[0]}~{recent_3m[-1]}) + 과거 {BACKFILL_CHUNK_MONTHS}개월 반복매매 백필({chunk_start}~{cursor}, 경계 {overlap_end} 포함)")
        combined = sorted(set(hist_months + recent_3m))
        return combined, (None if done else next_cursor), done, True

    # 4) 2006-01 백필 완료 이후: 최신 3개월만 갱신
    print(f"[INFO] 2006년 백필 완료 상태 → 최근 3개월 증분 갱신: {recent_3m[0]} ~ {recent_3m[-1]}")
    return recent_3m, None, True, True


def main():
    parser = argparse.ArgumentParser(description="국토부 서울 25개구 6종 v4 하이브리드 수집기 (반복매매 지수 · 2006 점진 백필)")
    parser.add_argument("--mode", choices=["daily", "backfill"], default="daily")
    parser.add_argument("--start", default="202501", help="backfill 시작년월 (YYYYMM)")
    parser.add_argument("--end", default="", help="backfill 종료년월 (YYYYMM, 기본=당월)")
    parser.add_argument("--out", default="data/molit_seoul_live.json")
    parser.add_argument("--max-minutes", type=int, default=MAX_RUNTIME_MINUTES, help="소프트 시간 제한(분). 초과 시 완료된 월만 저장 후 종료")
    args = parser.parse_args()

    api_key = os.environ.get("MOLIT_API_KEY", "").strip()
    if not api_key:
        raise SystemExit("환경변수 MOLIT_API_KEY가 설정되어 있지 않습니다.")

    kst_now = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=9)))
    end_ym = args.end or kst_now.strftime("%Y%m")

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    store = load_existing(out_path)

    target_yms, next_cursor, will_complete, refresh_anchors = plan_target_months(store, args.mode, end_ym, args.start)
    total_records = 0
    ep_names = list(ENDPOINTS.keys())
    completed_all_months = True
    completed_yms: list[str] = []
    run_t0 = time.time()
    max_seconds = max(0, args.max_minutes) * 60
    # 최신월 → 과거월 역순 수집: 중도 시간 제한 시에도 빈틈없는 연속 커서 갱신 보장
    ordered_yms = sorted(target_yms, reverse=True)

    # 이번 실행에서 수집된 원본 거래 버퍼: raw_buf[type_key][ym_dash][gu] = list[dict]
    raw_buf: dict[str, dict[str, dict[str, list[dict]]]] = {
        k: {} for k in (APT_SERIES_KEYS + SMOOTH_SERIES_KEYS)
    }
    raw_apt_all_sale: dict[str, dict[str, list[dict]]] = {}

    probe_ym = ordered_yms[1] if len(ordered_yms) >= 2 else ordered_yms[0]
    print(f"[PREFLIGHT] 서초구(11650) {probe_ym} apt_sale 응답 점검 중...", flush=True)
    try:
        key_param = api_key if "%" in api_key else urllib.parse.quote(api_key, safe="")
        probe_url = (
            f"{ENDPOINTS['apt_sale']}?serviceKey={key_param}"
            f"&LAWD_CD=11650&DEAL_YMD={probe_ym}&pageNo=1&numOfRows=1"
        )
        probe_req = urllib.request.Request(probe_url, headers={"User-Agent": "BooChart-MOLIT-Fetcher/4.0"})
        try:
            _pctx = urllib.request.urlopen(probe_req, timeout=12)
        except urllib.error.URLError as _ue:
            if isinstance(_ue.reason, ssl.SSLCertVerificationError) or "CERTIFICATE_VERIFY_FAILED" in str(_ue):
                _pctx = urllib.request.urlopen(probe_req, timeout=12, context=ssl._create_unverified_context())
            else:
                raise
        with _pctx as _presp:
            _praw = _presp.read()
        _proot = ET.fromstring(_praw)
        _pcode = (_proot.findtext(".//resultCode") or "").strip()
        if _pcode not in ("00", "000", ""):
            _pmsg = (_proot.findtext(".//resultMsg") or "Unknown API error").strip()
            raise SystemExit(f"[PREFLIGHT-FAIL] MOLIT API 오류 ({_pcode}): {_pmsg}")
        print(f"[PREFLIGHT OK] 서초구 {probe_ym} 정상 응답 확인 → 본 수집을 시작합니다.", flush=True)
    except SystemExit:
        raise
    except Exception as _pe:
        raise SystemExit(f"[PREFLIGHT-FAIL] apis.data.go.kr 연결/응답 실패 ({probe_ym}): {_pe}")

    with ThreadPoolExecutor(max_workers=5) as pool:
        for ym in ordered_yms:
            if max_seconds > 0 and completed_yms and (time.time() - run_t0) >= max_seconds:
                elapsed_m = (time.time() - run_t0) / 60.0
                print(f"[SAFE-STOP] 소프트 시간 제한({args.max_minutes}분) 도달 ({elapsed_m:.1f}분 경과) → 완료된 {len(completed_yms)}개월분만 저장 후 정상 종료합니다.", flush=True)
                completed_all_months = False
                break
            ym_dash = f"{ym[:4]}-{ym[4:6]}"
            t0 = time.time()
            ym_records = 0
            futures = {}
            for gu, lawd_cd in SEOUL_LAWD_CD.items():
                for ep_name in ep_names:
                    futures[pool.submit(_run_task, ep_name, api_key, lawd_cd, ym)] = (gu, ep_name)

            for fut in as_completed(futures):
                gu, ep_name = futures[fut]
                _, status, data = fut.result()
                if status != "ok" or data is None:
                    if status == "warn":
                        print(f"[WARN] {ym_dash} {gu} {ep_name}: {data}")
                    continue
                if ep_name == "apt_sale":
                    raw_apt_all_sale.setdefault(ym_dash, {})[gu] = data
                    raw_buf["apt_sale"].setdefault(ym_dash, {})[gu] = _pick_items(data, prefer_apt_band=True)
                    raw_buf["apt84_sale"].setdefault(ym_dash, {})[gu] = _pick_items(data, prefer_apt_band=False, strict_84=True)
                    ym_records += len(data)
                elif ep_name == "offi_sale":
                    raw_buf["officetel"].setdefault(ym_dash, {})[gu] = data
                    ym_records += len(data)
                elif ep_name == "villa_sale":
                    raw_buf["villa"].setdefault(ym_dash, {})[gu] = data
                    ym_records += len(data)
                elif ep_name == "apt_rent":
                    j_items, w_items = data
                    raw_buf["apt_jeonse"].setdefault(ym_dash, {})[gu] = _pick_items(j_items, prefer_apt_band=True)
                    raw_buf["apt_wolse"].setdefault(ym_dash, {})[gu] = _pick_items(w_items, prefer_apt_band=True)
                    raw_buf["apt84_jeonse"].setdefault(ym_dash, {})[gu] = _pick_items(j_items, prefer_apt_band=False, strict_84=True)
                    raw_buf["apt84_wolse"].setdefault(ym_dash, {})[gu] = _pick_items(w_items, prefer_apt_band=False, strict_84=True)
                    ym_records += len(j_items) + len(w_items)
                elif ep_name == "offi_rent":
                    j_items, w_items = data
                    raw_buf["officetel_jeonse"].setdefault(ym_dash, {})[gu] = j_items
                    raw_buf["officetel_wolse"].setdefault(ym_dash, {})[gu] = w_items
                    ym_records += len(j_items) + len(w_items)
                elif ep_name == "villa_rent":
                    j_items, w_items = data
                    raw_buf["villa_jeonse"].setdefault(ym_dash, {})[gu] = j_items
                    raw_buf["villa_wolse"].setdefault(ym_dash, {})[gu] = w_items
                    ym_records += len(j_items) + len(w_items)

            total_records += ym_records
            if ym_records > 0:
                completed_yms.append(ym)
            else:
                print(f"[CIRCUIT-BREAK] {ym_dash} 전 구간 0건(연속 타임아웃/차단 추정) → 시간 낭비 방지를 위해 즉시 중단합니다.", flush=True)
                completed_all_months = False
                break
            print(f"[MONTH] {ym_dash} 완료: {ym_records:,}건 ({time.time() - t0:.1f}s) | 누적 {(time.time() - run_t0)/60:.1f}분", flush=True)
            if len(_disabled_endpoints) == len(ep_names):
                print("[ERROR] 모든 API 엔드포인트가 중단되어 수집을 조기 종료합니다.")
                completed_all_months = False
                break

    if total_records == 0:
        raise SystemExit("[ERROR] 수집된 실거래 건수가 0건입니다. 기존 파일을 덮어쓰지 않고 종료합니다.")

    # 하이브리드 지수 계산: 아파트 6종 = 반복매매 지수, 오피스텔/빌라 6종 = 3개월 거래량 가중 보정
    print("[INDEX] 아파트 6종 반복매매 지수 + 오피스텔/빌라 3개월 가중 보정 계산 중...")
    for tk in APT_SERIES_KEYS:
        apply_repeat_sales_for_apt_series(store, tk, raw_buf[tk], refresh_anchors=refresh_anchors)
    for tk in SMOOTH_SERIES_KEYS:
        upsert_and_smooth_non_apt(store, tk, raw_buf[tk])

    if completed_all_months:
        store["backfillCursorYm"] = next_cursor
        store["backfillComplete"] = will_complete
    elif args.mode == "daily" and not store.get("backfillComplete") and completed_yms:
        # 역순 수집 중 조기 종료 시, 기존 커서부터 빈틈없이 완료된 연속 구간까지만 커서 전진
        done_set = set(completed_yms)
        cur = store.get("backfillCursorYm")
        if not cur and store.get("months"):
            cur = shift_ym_yyyymm(store["months"][0].replace("-", ""), -1)
        while cur and cur >= BACKFILL_FLOOR_YM and cur in done_set:
            cur = shift_ym_yyyymm(cur, -1)
        if cur and cur < BACKFILL_FLOOR_YM:
            store["backfillCursorYm"] = None
            store["backfillComplete"] = True
        else:
            store["backfillCursorYm"] = cur
            store["backfillComplete"] = False
        print(f"[SAFE-STOP] 부분 커서 갱신 완료 → 다음 backfillCursorYm={store['backfillCursorYm']}, backfillComplete={store['backfillComplete']}", flush=True)
    store["normalized84"] = True
    store["medianMode"] = True
    store["indexMethod"] = "repeat-sales-hybrid"
    store["aptAreaBand"] = "50-115"
    store["schemaVersion"] = 4
    store["generated"] = kst_now.strftime("%Y-%m-%d")
    store["updatedAtKst"] = kst_now.strftime("%Y-%m-%d %H:%M KST")
    out_path.write_text(json.dumps(store, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    print(
        f"저장 완료: {out_path} ({out_path.stat().st_size:,} bytes, "
        f"{len(store['months'])}개월 [{store['months'][0]}~{store['months'][-1]}], "
        f"총 {total_records:,}건, backfillComplete={store['backfillComplete']})"
    )
    # 추가 API 호출 없이 수집된 apt_sale 원본으로 data/apts/*.json (구별 단지 + _featured.json 기존 37개 대표단지) 월봉 OHLC 갱신 (격리 실행)
    try:
        apts_dir = out_path.parent / "apts"
        if apts_dir.is_dir():
            def _norm_apt_exact(s: str) -> str:
                s = (s or "").strip().lower()
                s = re.sub(r"\s+", "", s)
                s = re.sub(r"[()\[\]·.,\-_/]", "", s)
                s = re.sub(r"(아파트|주상복합)$", "", s)
                return s

            def _norm_apt_loose(s: str) -> str:
                k = _norm_apt_exact(s)
                k = re.sub(r"^(한보|gs|현대|삼성|대림|롯데|포스코|대우|sk|쌍용|두산|한신|신동아|우성|경남|삼익|삼호)", "", k)
                k = re.sub(r"단지$", "", k)
                return k

            def _apt_area_bucket(area: float) -> str:
                if 80.0 <= area <= 88.0:
                    return "84"
                if 56.0 <= area <= 63.0:
                    return "59"
                if 70.0 <= area <= 77.0:
                    return "74"
                if 110.0 <= area <= 119.0:
                    return "114"
                return str(int(round(area / 2.0) * 2))

            EXTRA_ALIASES = {
                "창동주공3단지": ["창동주공3단지(해등마을)", "창동주공(3단지)", "주공3단지", "주공3"],
                "신도림 대림e편한세상4차": ["신도림4차e-편한세상", "신도림4차e편한세상", "신도림대림4차", "대림4차"],
                "롯데캐슬 골드파크1차": ["금천롯데캐슬골드파크1차", "롯데캐슬골드파크1차"],
                "래미안원펜타스": ["래미안 원펜타스", "신반포15차"],
                "래미안트리니원": ["래미안 트리니원", "반포주공1단지3주구"],
                "래미안대치팰리스1단지": ["래미안대치팰리스", "래미안 대치팰리스"],
                "래미안대치팰리스2단지": ["래미안대치팰리스", "래미안 대치팰리스"],
                "서초푸르지오써밋 2단지": ["서초푸르지오써밋"],
                "청담파라곤2 2단지": ["청담파라곤2"],
                "신반포센트럴자이": ["신반포6차", "신반포센트럴자이"],
                "반포르엘": ["반포르엘", "신반포14차"],
                "반포르엘2차": ["반포르엘2차", "신반포14차"],
                "아크로리버뷰": ["아크로리버뷰신반포", "아크로리버뷰"],
                "현대6,7차아파트압구": ["현대6차", "현대7차", "현대6·7차", "현대67차"],
                "도곡동 현대하이페리온": ["현대하이페리온", "도곡현대하이페리온"],
                "삼성타워팰리스1차": ["타워팰리스1", "타워팰리스1차"],
                "삼성타워팰리스2차": ["타워팰리스2", "타워팰리스2차"],
                "세곡리엔파트4단지": ["세곡리엔파크4단지"],
            }

            def _build_idx(c_list: list[dict]):
                ex_idx, ls_idx = {}, {}
                for c_obj in c_list:
                    cname = c_obj.get("name", "")
                    names = [cname] + list(c_obj.get("aliases") or []) + list(EXTRA_ALIASES.get(cname) or [])
                    for nm in names:
                        k1 = _norm_apt_exact(nm)
                        k2 = _norm_apt_loose(nm)
                        if k1:
                            ex_idx.setdefault(k1, [])
                            if c_obj not in ex_idx[k1]:
                                ex_idx[k1].append(c_obj)
                        if k2 and len(k2) >= 2:
                            ls_idx.setdefault(k2, [])
                            if c_obj not in ls_idx[k2]:
                                ls_idx[k2].append(c_obj)
                return ex_idx, ls_idx

            def _apply_month_items(c_list: list[dict], ex_idx: dict, ls_idx: dict, ym_d: str, items: list[dict], require_dong: bool) -> int:
                grouped = {}
                obj_by_id = {id(c_obj): c_obj for c_obj in c_list}
                for it in items:
                    cname = it.get("cname", "")
                    targets = ex_idx.get(_norm_apt_exact(cname))
                    if not targets:
                        targets = ls_idx.get(_norm_apt_loose(cname))
                    if not targets:
                        continue
                    area_val = float(it.get("area") or 84.0)
                    if area_val <= 10:
                        continue
                    area_key = _apt_area_bucket(area_val)
                    it_dong = (it.get("dong") or "").strip()
                    for t_obj in targets:
                        t_dong = (t_obj.get("dong") or "").strip()
                        if require_dong and t_dong and it_dong and t_dong != it_dong:
                            continue
                        grouped.setdefault((id(t_obj), area_key), []).append(
                            (it.get("day", 15), it.get("raw_price", 0), it.get("built_year", 0))
                        )
                cnt = 0
                for (oid, area_key), rows in grouped.items():
                    rows = [r for r in rows if r[1] > 0]
                    if not rows:
                        continue
                    rows.sort(key=lambda r: r[0])
                    prices = [r[1] for r in rows]
                    c_obj = obj_by_id[oid]
                    if not c_obj.get("yr") and rows[0][2] > 1960:
                        c_obj["yr"] = rows[0][2]
                    c_obj.setdefault("molit", {}).setdefault(area_key, {})[ym_d] = [
                        prices[0], max(prices), min(prices), prices[-1], len(prices)
                    ]
                    cnt += 1
                return cnt

            for gu_file in sorted(apts_dir.glob("*.json")):
                payload = json.loads(gu_file.read_text(encoding="utf-8"))
                c_list = payload.get("complexes") or []
                if not c_list:
                    continue
                updated_cnt = 0
                if gu_file.name == "_featured.json":
                    by_gu = {}
                    for c_obj in c_list:
                        g = c_obj.get("gu")
                        if g:
                            by_gu.setdefault(g, []).append(c_obj)
                    for g_name, g_list in by_gu.items():
                        ex_idx, ls_idx = _build_idx(g_list)
                        for ym_d, gu_map in raw_apt_all_sale.items():
                            items = gu_map.get(g_name) or []
                            if items:
                                updated_cnt += _apply_month_items(g_list, ex_idx, ls_idx, ym_d, items, require_dong=True)
                else:
                    gu_name = gu_file.stem
                    ex_idx, ls_idx = _build_idx(c_list)
                    for ym_d, gu_map in raw_apt_all_sale.items():
                        items = gu_map.get(gu_name) or []
                        if items:
                            updated_cnt += _apply_month_items(c_list, ex_idx, ls_idx, ym_d, items, require_dong=False)
                if updated_cnt > 0:
                    payload["generated"] = kst_now.strftime("%Y-%m-%d")
                    gu_file.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
                    print(f"[APTS] {gu_file.name} 단지 월봉 {updated_cnt:,}건 갱신 완료")
    except Exception as e:
        print(f"[WARN] 단지별 월봉 파일 갱신 생략: {e}")


if __name__ == "__main__":
    main()
