#!/usr/bin/env python3
"""
서초구·강남구 개별 아파트(data/apts/서초구.json, 강남구.json) 국토부 실거래가 전용 고속 수집기
- 기본 최근 36개월(2024-01 ~ 당월): 총 72회 API 호출 (~30초 내 완료)
- 기존 fetch_molit.py / molit_seoul_live.json은 전혀 건드리지 않음
"""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import datetime
import json
import os
from pathlib import Path
import re
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

TARGET_GUS = {
    "서초구": "11650",
    "강남구": "11680",
}

APT_SALE_ENDPOINT = "https://apis.data.go.kr/1613000/RTMSDataSvcAptTrade/getRTMSDataSvcAptTrade"


def make_ssl_context():
    for ca in ("/etc/ssl/cert.pem", "/opt/homebrew/etc/openssl@3/cert.pem"):
        if os.path.exists(ca):
            return ssl.create_default_context(cafile=ca)
    return ssl.create_default_context()


SSL_CTX = make_ssl_context()


def iter_ym(start_ym: str, end_ym: str):
    y, m = int(start_ym[:4]), int(start_ym[4:6])
    ey, em = int(end_ym[:4]), int(end_ym[4:6])
    while (y, m) <= (ey, em):
        yield f"{y:04d}{m:02d}"
        m += 1
        if m > 12:
            y += 1
            m = 1


def norm_name(s: str) -> str:
    s = (s or "").strip().lower()
    s = re.sub(r"[\s·\-_()\[\]]+", "", s)
    s = re.sub(r"아파트$", "", s)
    return s


def norm_name_loose(s: str) -> str:
    s = norm_name(s)
    s = re.sub(r"^(한보|gs|현대|삼성|대림|대우|롯데|포스코|신동아|우성|삼익|한신)", "", s)
    s = re.sub(r"단지$", "", s)
    return s


def area_bucket_key(area: float) -> str:
    # 84.5~84.9 -> "84", 59.5~59.9 -> "59", 그 외는 2㎡ 단위 반올림
    if 80.0 <= area <= 88.0:
        return "84"
    if 56.0 <= area <= 63.0:
        return "59"
    if 70.0 <= area <= 77.0:
        return "74"
    if 110.0 <= area <= 119.0:
        return "114"
    return str(int(round(area / 2.0) * 2))


def fetch_month_trades(api_key: str, lawd_cd: str, deal_ymd: str) -> list[dict]:
    key_param = api_key if "%" in api_key else urllib.parse.quote(api_key, safe="")
    url = (
        f"{APT_SALE_ENDPOINT}?serviceKey={key_param}"
        f"&LAWD_CD={lawd_cd}&DEAL_YMD={deal_ymd}&pageNo=1&numOfRows=9999"
    )
    req = urllib.request.Request(url, headers={"User-Agent": "BooChart-SG-Apts/1.0"})
    last_err = None
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=15, context=SSL_CTX) as resp:
                raw = resp.read()
            root = ET.fromstring(raw)
            code = (root.findtext(".//resultCode") or "").strip()
            if code not in ("00", "000", ""):
                msg = (root.findtext(".//resultMsg") or "Unknown API error").strip()
                raise RuntimeError(f"MOLIT API Error ({code}): {msg}")
            out = []
            for item in root.findall(".//item"):
                if (item.findtext("cdealType") or "").strip():
                    continue
                amt_str = (item.findtext("dealAmount") or "").replace(",", "").strip()
                area_str = (item.findtext("excluUseAr") or "").replace(",", "").strip()
                cname = (item.findtext("aptNm") or "").strip()
                day_str = (item.findtext("dealDay") or "15").strip()
                byr_str = (item.findtext("buildYear") or "0").strip()
                if not amt_str.isdigit() or not cname:
                    continue
                try:
                    area = float(area_str)
                except ValueError:
                    continue
                val = int(amt_str)
                if val > 0 and area >= 15.0:
                    out.append({
                        "cname": cname,
                        "price": val,
                        "area": area,
                        "day": int(day_str) if day_str.isdigit() else 15,
                        "yr": int(byr_str) if byr_str.isdigit() else 0,
                    })
            return out
        except Exception as e:
            last_err = e
            time.sleep(0.8 * (attempt + 1))
    raise last_err


def main():
    parser = argparse.ArgumentParser(description="서초구·강남구 개별 아파트 국토부 실거래 월봉 수집기")
    parser.add_argument("--start", default="202401", help="시작년월 YYYYMM (기본: 202401)")
    parser.add_argument("--end", default="", help="종료년월 YYYYMM (기본: 당월)")
    parser.add_argument("--apts-dir", default="data/apts")
    args = parser.parse_args()

    api_key = os.environ.get("MOLIT_API_KEY", "").strip()
    if not api_key:
        raise SystemExit("환경변수 MOLIT_API_KEY가 비어 있습니다.")

    kst_now = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=9)))
    end_ym = args.end or kst_now.strftime("%Y%m")
    yms = list(iter_ym(args.start, end_ym))
    apts_dir = Path(args.apts_dir)

    print(f"[START] 서초구·강남구 {len(yms)}개월({yms[0]}~{yms[-1]}) 실거래 수집 시작 (총 {len(yms) * len(TARGET_GUS)}회 호출)...")
    t0 = time.time()

    raw_by_gu_ym: dict[str, dict[str, list[dict]]] = {gu: {} for gu in TARGET_GUS}
    tasks = [(gu, code, ym) for gu, code in TARGET_GUS.items() for ym in yms]
    done = 0
    total_trades = 0

    with ThreadPoolExecutor(max_workers=4) as pool:
        futs = {pool.submit(fetch_month_trades, api_key, code, ym): (gu, ym) for gu, code, ym in tasks}
        for fut in as_completed(futs):
            gu, ym = futs[fut]
            done += 1
            try:
                rows = fut.result()
                raw_by_gu_ym[gu][f"{ym[:4]}-{ym[4:6]}"] = rows
                total_trades += len(rows)
            except Exception as e:
                print(f"[WARN] {gu} {ym} 실패: {e}")
            if done % 12 == 0 or done == len(tasks):
                print(f"  진행 {done}/{len(tasks)} ({total_trades:,}건 수집, {time.time() - t0:.1f}s)")

    for gu in TARGET_GUS:
        gu_file = apts_dir / f"{gu}.json"
        if not gu_file.exists():
            print(f"[SKIP] {gu_file} 없음")
            continue
        payload = json.loads(gu_file.read_text(encoding="utf-8"))
        c_list = payload.get("complexes") or []

        exact_idx: dict[str, list[dict]] = {}
        loose_idx: dict[str, list[dict]] = {}
        for c_obj in c_list:
            c_obj["molit"] = {}
            ek = norm_name(c_obj.get("name", ""))
            lk = norm_name_loose(c_obj.get("name", ""))
            if ek:
                exact_idx.setdefault(ek, []).append(c_obj)
            if lk and len(lk) >= 3:
                loose_idx.setdefault(lk, []).append(c_obj)

        matched_trades = 0
        for ym_dash, rows in sorted(raw_by_gu_ym[gu].items()):
            grouped: dict[tuple[int, str], list[tuple[int, int, int]]] = {}
            obj_by_id = {id(c): c for c in c_list}
            for r in rows:
                ek = norm_name(r["cname"])
                targets = exact_idx.get(ek)
                if not targets:
                    lk = norm_name_loose(r["cname"])
                    targets = loose_idx.get(lk)
                if not targets:
                    continue
                akey = area_bucket_key(r["area"])
                matched_trades += 1
                for t_obj in targets:
                    grouped.setdefault((id(t_obj), akey), []).append((r["day"], r["price"], r["yr"]))

            for (oid, akey), items in grouped.items():
                items.sort(key=lambda x: x[0])
                prices = [x[1] for x in items]
                c_obj = obj_by_id[oid]
                if not c_obj.get("yr") and items[0][2] > 1960:
                    c_obj["yr"] = items[0][2]
                c_obj.setdefault("molit", {}).setdefault(akey, {})[ym_dash] = [
                    prices[0], max(prices), min(prices), prices[-1], len(prices)
                ]

        matched_complexes = sum(1 for c in c_list if c.get("molit"))
        payload["generated"] = kst_now.strftime("%Y-%m-%d")
        payload["updatedAtKst"] = kst_now.strftime("%Y-%m-%d %H:%M KST")
        gu_file.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        print(f"[DONE] {gu_file}: {matched_complexes}/{len(c_list)}개 단지 실거래 매칭 ({matched_trades:,}건, {gu_file.stat().st_size:,} bytes)")

        # 주요 확인용 단지 최신 실거래 출력
        for sample_kw in ("서초힐스", "원펜타스", "네이처힐", "은마", "개포자이"):
            for c in c_list:
                if sample_kw in c.get("name", "") and c.get("molit"):
                    ak = "84" if "84" in c["molit"] else next(iter(c["molit"].keys()))
                    last_ym = sorted(c["molit"][ak].keys())[-1]
                    last_c = c["molit"][ak][last_ym][3]
                    print(f"   예시 · {c['name']} ({ak}㎡, {last_ym}): {last_c/10000:.2f}억")
                    break


if __name__ == "__main__":
    main()
