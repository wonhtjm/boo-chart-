#!/usr/bin/env python3
"""
국토교통부 실거래가 Open API 통합 수집기 (富차트 전용 · 6개 API 전체 × 구·동별 × 매매·전세·월세 × 84㎡ 환산)
- 환경변수 MOLIT_API_KEY (공공데이터포털 공통 인증키 1개로 6개 API 전부 호출)
- ThreadPoolExecutor 병렬 호출로 수집 속도 5~6배 단축 (14개월 전체 약 1~2분)
- 트래픽 초과(22)·미등록/미활용 API(30/32 등) 감지 시 해당 엔드포인트만 즉시 중단해 쿼터·시간 낭비 방지
- 수집 성공 건수가 0건이면 기존 JSON 파일을 절대 덮어쓰지 않고 종료
"""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import datetime
import json
import os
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


def _fetch_xml(endpoint: str, api_key: str, lawd_cd: str, deal_ymd: str) -> ET.Element:
    key_param = api_key if "%" in api_key else urllib.parse.quote(api_key, safe="")
    url = (
        f"{endpoint}?serviceKey={key_param}"
        f"&LAWD_CD={lawd_cd}&DEAL_YMD={deal_ymd}&pageNo=1&numOfRows=9999"
    )
    req = urllib.request.Request(url, headers={"User-Agent": "BooChart-MOLIT-Fetcher/3.1"})
    last_err = None
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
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


def fetch_sale_items(endpoint: str, api_key: str, lawd_cd: str, deal_ymd: str) -> list[dict]:
    root = _fetch_xml(endpoint, api_key, lawd_cd, deal_ymd)
    items = []
    for item in root.findall(".//item"):
        if (item.findtext("cdealType") or "").strip():
            continue
        amt_str = (item.findtext("dealAmount") or "").replace(",", "").strip()
        area = _parse_area((item.findtext("excluUseAr") or "").replace(",", "").strip())
        dong = (item.findtext("umdNm") or "").strip()
        if amt_str.isdigit():
            val = int(amt_str)
            if val > 0 and area >= 12.0:
                norm84 = int(round(val * (84.0 / area)))
                items.append({"price": norm84, "dong": dong})
    return items


def fetch_rent_items(endpoint: str, api_key: str, lawd_cd: str, deal_ymd: str) -> tuple[list[dict], list[dict]]:
    """단일 전월세 API 호출로 순수 전세(monthlyRent==0)와 월세(monthlyRent>0)를 동시에 분리 수집."""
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
        if area < 12.0:
            continue
        mrent = int(mrent_str) if mrent_str.isdigit() else 0
        dep = int(dep_str) if dep_str.isdigit() else 0
        if mrent == 0 and dep > 0:
            norm84 = int(round(dep * (84.0 / area)))
            jeonse_items.append({"price": norm84, "dong": dong})
        elif mrent > 0:
            norm84_rent = int(round(mrent * (84.0 / area)))
            if norm84_rent > 0:
                wolse_items.append({"price": norm84_rent, "dong": dong})
    return jeonse_items, wolse_items


def fresh_store() -> dict:
    return {
        "source": "국토교통부 실거래가 공개시스템 Open API (6종 · 구/동별 매매·전세·월세 · 84㎡ 환산 원본)",
        "normalized84": True,
        "schemaVersion": 2,
        "months": [],
        "monthly": {gu: {"p": [], "q": [], "c": []} for gu in SEOUL_LAWD_CD},
        "dongs": {},
        "byType": {},
        "dongsByType": {},
    }


def load_existing(out_path: Path) -> dict:
    if out_path.exists():
        try:
            data = json.loads(out_path.read_text(encoding="utf-8"))
            if data.get("normalized84") is not True or data.get("schemaVersion", 0) < 2:
                print("[INFO] 구버전 데이터 감지 → 6종 구/동별 84㎡ 환산 기준으로 재구축합니다.")
                return fresh_store()
            data.setdefault("dongs", {})
            data.setdefault("byType", {})
            data.setdefault("dongsByType", {})
            return data
        except Exception:
            pass
    return fresh_store()


def _upsert_dongs_for_type(store: dict, type_key: str, ym_dash: str, gu: str, items: list[dict]):
    by_dong: dict[str, list[int]] = {}
    for x in items:
        if x["dong"]:
            by_dong.setdefault(x["dong"], []).append(x["price"])
    if not by_dong:
        return
    gu_dongs = store.setdefault("dongsByType", {}).setdefault(type_key, {}).setdefault(gu, {})
    for d_name, d_prices in by_dong.items():
        rec = {
            "p": int(round(sum(d_prices) / len(d_prices))),
            "q": int(round(statistics.median(d_prices))),
            "c": len(d_prices),
        }
        gu_dongs.setdefault(d_name, {})[ym_dash] = rec
        if type_key == "apt_sale":
            store.setdefault("dongs", {}).setdefault(gu, {}).setdefault(d_name, {})[ym_dash] = rec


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
        _upsert_dongs_for_type(store, "apt_sale", ym_dash, gu, items)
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
    _upsert_dongs_for_type(store, type_key, ym_dash, gu, items)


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


def main():
    parser = argparse.ArgumentParser(description="국토부 서울 25개구 6종 구/동별 병렬 수집기 (84㎡ 환산)")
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

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    store = load_existing(out_path)

    villa_backfill_only_before = None
    if args.mode == "daily":
        if len(store.get("months", [])) < 14:
            start_ym = shift_ym_yyyymm(end_ym, -13)
            print(f"[INFO] 14개월 6종 구/동별 병렬 초기 구축: {start_ym} ~ {end_ym}")
        elif not store.get("byType", {}).get("villa"):
            start_ym = shift_ym_yyyymm(end_ym, -13)
            villa_backfill_only_before = shift_ym_yyyymm(end_ym, -1)
            print(f"[INFO] 빌라 매매(RTMSDataSvcRHTrade2) 14개월 보충 + 최근 2개월 전체 갱신: {start_ym} ~ {end_ym}")
        else:
            start_ym = shift_ym_yyyymm(end_ym, -1)
            print(f"[INFO] 일일 증분 수집: {start_ym} ~ {end_ym}")
    else:
        start_ym = args.start
        print(f"[INFO] 백필 수집: {start_ym} ~ {end_ym}")

    total_records = 0
    ep_names = list(ENDPOINTS.keys())

    with ThreadPoolExecutor(max_workers=3) as pool:
        for ym in iter_ym(start_ym, end_ym):
            ym_dash = f"{ym[:4]}-{ym[4:6]}"
            t0 = time.time()
            ym_records = 0
            active_eps = ["villa_sale"] if (villa_backfill_only_before and ym < villa_backfill_only_before) else ep_names
            futures = {}
            for gu, lawd_cd in SEOUL_LAWD_CD.items():
                for ep_name in active_eps:
                    futures[pool.submit(_run_task, ep_name, api_key, lawd_cd, ym)] = (gu, ep_name)

            for fut in as_completed(futures):
                gu, ep_name = futures[fut]
                _, status, data = fut.result()
                if status != "ok" or data is None:
                    if status == "warn":
                        print(f"[WARN] {ym_dash} {gu} {ep_name}: {data}")
                    continue
                if ep_name == "apt_sale":
                    upsert_apt_sale(store, ym_dash, gu, data)
                    ym_records += len(data)
                elif ep_name == "offi_sale":
                    upsert_extra_type(store, "officetel", ym_dash, gu, data)
                    ym_records += len(data)
                elif ep_name == "villa_sale":
                    upsert_extra_type(store, "villa", ym_dash, gu, data)
                    ym_records += len(data)
                elif ep_name == "apt_rent":
                    j_items, w_items = data
                    upsert_extra_type(store, "apt_jeonse", ym_dash, gu, j_items)
                    upsert_extra_type(store, "apt_wolse", ym_dash, gu, w_items)
                    ym_records += len(j_items) + len(w_items)
                elif ep_name == "offi_rent":
                    j_items, w_items = data
                    upsert_extra_type(store, "officetel_jeonse", ym_dash, gu, j_items)
                    upsert_extra_type(store, "officetel_wolse", ym_dash, gu, w_items)
                    ym_records += len(j_items) + len(w_items)
                elif ep_name == "villa_rent":
                    j_items, w_items = data
                    upsert_extra_type(store, "villa_jeonse", ym_dash, gu, j_items)
                    upsert_extra_type(store, "villa_wolse", ym_dash, gu, w_items)
                    ym_records += len(j_items) + len(w_items)

            total_records += ym_records
            print(f"[MONTH] {ym_dash} 완료: {ym_records:,}건 ({time.time() - t0:.1f}s)")
            if len(_disabled_endpoints) == len(ep_names):
                print("[ERROR] 모든 API 엔드포인트가 중단되어 수집을 조기 종료합니다.")
                break

    if total_records == 0:
        raise SystemExit("[ERROR] 수집된 실거래 건수가 0건입니다. 기존 파일을 덮어쓰지 않고 종료합니다.")

    store["normalized84"] = True
    store["schemaVersion"] = 2
    store["generated"] = kst_now.strftime("%Y-%m-%d")
    store["updatedAtKst"] = kst_now.strftime("%Y-%m-%d %H:%M KST")
    out_path.write_text(json.dumps(store, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    print(f"저장 완료: {out_path} ({out_path.stat().st_size:,} bytes, {len(store['months'])}개월, 총 {total_records:,}건)")


if __name__ == "__main__":
    main()
