#!/usr/bin/env python3
"""
富차트 단지별 국토부 실거래가 월봉 OHLC 일괄 백필 스크립트
- 대상:
  1) data/apts/{구}.json (예: 서초구.json 166개 + 강남구.json 236개)
  2) data/apts/_featured.json (기존 내장 서울 25개구 대표 37개 아파트)
- 기본 기간: 2021-06 ~ 현재월 (이미 molit_seoul_live.json이 수집한 구간과 빈틈없이 일치,
  2021-05 이전 및 매일 신규 실거래는 GitHub Actions의 fetch_molit.py가 자동 누적)
- 매칭 규칙: fetch_molit.py와 100% 동일한 단지명 정규화 + 전용면적 버킷(84/59/74/114/2㎡)
- 사용법:
    export MOLIT_API_KEY="발급받은_인증키"
    python3 scripts/fetch_sg_apts.py
    # 특정 구만 빠르게 테스트: python3 scripts/fetch_sg_apts.py --gus 서초구,강남구 --start 202401
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import datetime as dt
import json
import os
from pathlib import Path
import re
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

API_URL = "https://apis.data.go.kr/1613000/RTMSDataSvcAptTrade/getRTMSDataSvcAptTrade"

SEOUL_GU_CODES = {
    "종로구": "11110", "중구": "11140", "용산구": "11170", "성동구": "11200", "광진구": "11215",
    "동대문구": "11230", "중랑구": "11260", "성북구": "11290", "강북구": "11305", "도봉구": "11320",
    "노원구": "11350", "은평구": "11380", "서대문구": "11410", "마포구": "11440", "양천구": "11470",
    "강서구": "11500", "구로구": "11530", "금천구": "11545", "영등포구": "11560", "동작구": "11590",
    "관악구": "11620", "서초구": "11650", "강남구": "11680", "송파구": "11710", "강동구": "11740",
}


def norm_name(s: str) -> str:
    s = (s or "").strip().lower()
    s = re.sub(r"\s+", "", s)
    s = re.sub(r"[()\[\]·.,\-_/]", "", s)
    s = re.sub(r"(아파트|주상복합)$", "", s)
    return s


def norm_name_loose(s: str) -> str:
    k = norm_name(s)
    k = re.sub(r"^(한보|gs|현대|삼성|대림|롯데|포스코|대우|sk|쌍용|두산|한신|신동아|우성|경남|삼익|삼호)", "", k)
    k = re.sub(r"단지$", "", k)
    return k


def area_bucket_key(area: float) -> str:
    if 80.0 <= area <= 88.0:
        return "84"
    if 56.0 <= area <= 63.0:
        return "59"
    if 70.0 <= area <= 77.0:
        return "74"
    if 110.0 <= area <= 119.0:
        return "114"
    return str(int(round(area / 2.0) * 2))


def iter_months(start_ym: str, end_ym: str) -> list[str]:
    sy, sm = int(start_ym[:4]), int(start_ym[4:6])
    ey, em = int(end_ym[:4]), int(end_ym[4:6])
    out = []
    y, m = sy, sm
    while (y, m) <= (ey, em):
        out.append(f"{y:04d}{m:02d}")
        m += 1
        if m > 12:
            m = 1
            y += 1
    return out


def fetch_month_raw(api_key: str, lawd_cd: str, deal_ymd: str, raise_on_error: bool = False) -> list[dict]:
    items = []
    key_param = api_key if "%" in api_key else urllib.parse.quote(api_key, safe="")
    url = (
        f"{API_URL}?serviceKey={key_param}"
        f"&LAWD_CD={lawd_cd}&DEAL_YMD={deal_ymd}&pageNo=1&numOfRows=9999"
    )
    raw = None
    last_err = None
    for attempt in range(3):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "BooChart-MOLIT-Fetcher/4.0"})
            try:
                _resp_ctx = urllib.request.urlopen(req, timeout=20)
            except urllib.error.URLError as _ue:
                if isinstance(_ue.reason, ssl.SSLCertVerificationError) or "CERTIFICATE_VERIFY_FAILED" in str(_ue):
                    _resp_ctx = urllib.request.urlopen(req, timeout=20, context=ssl._create_unverified_context())
                else:
                    raise
            with _resp_ctx as resp:
                raw = resp.read()
            break
        except Exception as e:
            last_err = e
            if attempt == 2:
                if raise_on_error:
                    raise RuntimeError(f"HTTP/네트워크 오류 ({lawd_cd} {deal_ymd}): {e}") from e
                print(f"  [WARN] {lawd_cd} {deal_ymd} 요청 실패: {e}", flush=True)
                return items
            time.sleep(0.6 * (attempt + 1))
    if not raw:
        return items
    try:
        root = ET.fromstring(raw)
    except ET.ParseError as e:
        if raise_on_error:
            raise RuntimeError(f"XML 파싱 실패 ({lawd_cd} {deal_ymd}): {raw[:200]!r}") from e
        return items

    rc = (root.findtext(".//resultCode") or "").strip()
    if rc and rc not in ("00", "000"):
        rm = (root.findtext(".//resultMsg") or "").strip()
        if raise_on_error:
            raise RuntimeError(f"MOLIT API 오류 code={rc} msg={rm}")
        print(f"  [WARN] {lawd_cd} {deal_ymd} code={rc} msg={rm}", flush=True)
        return items

    node_items = root.findall(".//item")
    for it in node_items:
        cdeal = (it.findtext("cdealType") or "").strip()
        if cdeal:
            continue
        apt_nm = (it.findtext("aptNm") or it.findtext("아파트") or "").strip()
        dong_nm = (it.findtext("umdNm") or it.findtext("법정동") or "").strip()
        amt_s = (it.findtext("dealAmount") or it.findtext("거래금액") or "").replace(",", "").strip()
        area_s = (it.findtext("excluUseAr") or it.findtext("전용면적") or "").replace(",", "").strip()
        day_s = (it.findtext("dealDay") or it.findtext("일") or "15").strip()
        yr_s = (it.findtext("buildYear") or it.findtext("건축년도") or "0").strip()
        try:
            price = int(amt_s)
            area = float(area_s)
            day = int(day_s) if day_s.isdigit() else 15
            yr = int(yr_s) if yr_s.isdigit() else 0
        except ValueError:
            continue
        if price <= 0 or area <= 10:
            continue
        items.append({
            "name": apt_nm,
            "dong": dong_nm,
            "price": price,
            "area": area,
            "day": day,
            "yr": yr,
        })

    return items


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


def build_complex_index(complexes: list[dict]) -> tuple[dict[str, list[dict]], dict[str, list[dict]]]:
    exact_idx: dict[str, list[dict]] = {}
    loose_idx: dict[str, list[dict]] = {}
    for c in complexes:
        cname = c.get("name", "")
        names = [cname] + list(c.get("aliases") or []) + list(EXTRA_ALIASES.get(cname) or [])
        for nm in names:
            k1 = norm_name(nm)
            k2 = norm_name_loose(nm)
            if k1:
                exact_idx.setdefault(k1, [])
                if c not in exact_idx[k1]:
                    exact_idx[k1].append(c)
            if k2 and len(k2) >= 2:
                loose_idx.setdefault(k2, [])
                if c not in loose_idx[k2]:
                    loose_idx[k2].append(c)
    return exact_idx, loose_idx


def apply_items_to_complexes(
    complexes: list[dict],
    exact_idx: dict[str, list[dict]],
    loose_idx: dict[str, list[dict]],
    ym_dash: str,
    items: list[dict],
    require_dong_match: bool = False,
) -> int:
    grouped: dict[tuple[int, str], list[tuple[int, int, int]]] = {}
    obj_by_id = {id(c): c for c in complexes}

    for it in items:
        k1 = norm_name(it["name"])
        targets = exact_idx.get(k1)
        if not targets:
            k2 = norm_name_loose(it["name"])
            targets = loose_idx.get(k2)
        if not targets:
            continue
        bkey = area_bucket_key(it["area"])
        it_dong = (it.get("dong") or "").strip()
        for t in targets:
            t_dong = (t.get("dong") or "").strip()
            if require_dong_match and t_dong and it_dong and t_dong != it_dong:
                continue
            grouped.setdefault((id(t), bkey), []).append((it["day"], it["price"], it["yr"]))

    updated = 0
    for (oid, bkey), rows in grouped.items():
        rows.sort(key=lambda r: r[0])
        prices = [r[1] for r in rows]
        c = obj_by_id[oid]
        if not c.get("yr") and rows[0][2] > 1960:
            c["yr"] = rows[0][2]
        c.setdefault("molit", {}).setdefault(bkey, {})[ym_dash] = [
            prices[0],
            max(prices),
            min(prices),
            prices[-1],
            len(prices),
        ]
        updated += 1
    return updated


def main():
    parser = argparse.ArgumentParser(description="富차트 단지별 국토부 실거래가 월봉 OHLC 일괄 백필")
    parser.add_argument("--start", default="202106", help="시작 연월 YYYYMM (기본: 202106)")
    parser.add_argument("--end", default=dt.date.today().strftime("%Y%m"), help="종료 연월 YYYYMM (기본: 이번달)")
    parser.add_argument("--gus", default="ALL", help="대상 구 콤마 구분 (기본: ALL = data/apts/*.json + _featured.json 해당 구 전체)")
    parser.add_argument("--workers", type=int, default=3, help="동시 요청 수 (기본: 3)")
    args = parser.parse_args()

    api_key = (os.environ.get("MOLIT_API_KEY") or "").strip()
    if not api_key:
        print("[ERROR] MOLIT_API_KEY 환경변수가 비어 있습니다.", file=sys.stderr)
        sys.exit(1)

    repo_root = Path(__file__).resolve().parent.parent
    apts_dir = repo_root / "data" / "apts"
    featured_path = apts_dir / "_featured.json"
    featured_payload = None
    featured_by_gu: dict[str, list[dict]] = {}
    if featured_path.exists():
        featured_payload = json.loads(featured_path.read_text(encoding="utf-8"))
        for c in featured_payload.get("complexes") or []:
            g = c.get("gu")
            if g:
                featured_by_gu.setdefault(g, []).append(c)

    if args.gus.strip().upper() == "ALL":
        target_gus_set = set(featured_by_gu.keys())
        for f in apts_dir.glob("*.json"):
            if not f.name.startswith("_") and f.stem in SEOUL_GU_CODES:
                target_gus_set.add(f.stem)
        # 서초구/강남구를 먼저 처리하도록 정렬
        priority = ["서초구", "강남구", "송파구", "강동구", "용산구", "성동구", "마포구"]
        target_gus = [g for g in priority if g in target_gus_set] + sorted(g for g in target_gus_set if g not in priority)
    else:
        target_gus = [g.strip() for g in args.gus.split(",") if g.strip() in SEOUL_GU_CODES]

    months = iter_months(args.start, args.end)
    today_str = dt.date.today().strftime("%Y-%m-%d")
    # 1회 사전 점검: 인증키·엔드포인트 오류 시 0건으로 덮어쓰지 않고 즉시 중단
    probe_ym = months[-2] if len(months) >= 2 else months[-1]
    print(f"[PREFLIGHT] 서초구(11650) {probe_ym} API 응답 점검 중...", flush=True)
    try:
        probe_items = fetch_month_raw(api_key, "11650", probe_ym, raise_on_error=True)
    except Exception as e:
        print(f"[ERROR] 사전 점검 실패 → 파일을 수정하지 않고 종료합니다: {e}", file=sys.stderr)
        sys.exit(1)
    if not probe_items:
        print(f"[ERROR] 사전 점검 결과 0건 ({probe_ym}) → 인증키나 엔드포인트를 확인해 주세요.", file=sys.stderr)
        sys.exit(1)
    print(f"[PREFLIGHT OK] 서초구 {probe_ym} 실거래 {len(probe_items):,}건 확인 완료!", flush=True)
    print(
        f"[START] 대상 {len(target_gus)}개구 × {len(months)}개월 ({args.start}~{args.end}, "
        f"총 {len(target_gus) * len(months):,}콜, workers={args.workers})",
        flush=True,
    )

    for gi, gu in enumerate(target_gus, 1):
        code = SEOUL_GU_CODES[gu]
        gu_path = apts_dir / f"{gu}.json"
        gu_payload = None
        gu_complexes: list[dict] = []
        gu_exact, gu_loose = {}, {}
        if gu_path.exists():
            gu_payload = json.loads(gu_path.read_text(encoding="utf-8"))
            gu_complexes = gu_payload.get("complexes") or []
            gu_exact, gu_loose = build_complex_index(gu_complexes)

        feat_complexes = featured_by_gu.get(gu) or []
        feat_exact, feat_loose = build_complex_index(feat_complexes) if feat_complexes else ({}, {})

        if not gu_complexes and not feat_complexes:
            continue

        print(
            f"\n[{gi}/{len(target_gus)}] {gu}({code}) 수집 시작 "
            f"(전체단지 {len(gu_complexes)}개, 기존대표 {len(feat_complexes)}개)...",
            flush=True,
        )
        t0 = time.time()
        gu_updates = 0
        feat_updates = 0

        def _fetch_one(ym: str) -> tuple[str, list[dict]]:
            res = fetch_month_raw(api_key, code, ym)
            time.sleep(0.05)
            return ym, res

        with ThreadPoolExecutor(max_workers=max(1, min(args.workers, 5))) as pool:
            futs = [pool.submit(_fetch_one, ym) for ym in months]
            done_cnt = 0
            for fut in as_completed(futs):
                ym, items = fut.result()
                done_cnt += 1
                ym_dash = f"{ym[:4]}-{ym[4:6]}"
                if items:
                    if gu_complexes:
                        gu_updates += apply_items_to_complexes(
                            gu_complexes, gu_exact, gu_loose, ym_dash, items, require_dong_match=False
                        )
                    if feat_complexes:
                        feat_updates += apply_items_to_complexes(
                            feat_complexes, feat_exact, feat_loose, ym_dash, items, require_dong_match=True
                        )
                if done_cnt % 24 == 0 or done_cnt == len(months):
                    print(f"  {gu}: {done_cnt}/{len(months)}개월 완료 ({time.time() - t0:.1f}s)", flush=True)

        if gu_payload is not None:
            gu_matched = sum(1 for c in gu_complexes if c.get("molit"))
            gu_payload["generated"] = today_str
            gu_path.write_text(json.dumps(gu_payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
            print(
                f"  -> {gu_path.name} 저장: {gu_matched}/{len(gu_complexes)}개 단지 매칭, "
                f"월봉 {gu_updates:,}건 ({gu_path.stat().st_size:,} bytes)",
                flush=True,
            )

        if featured_payload is not None and feat_complexes:
            feat_matched = sum(1 for c in feat_complexes if c.get("molit"))
            featured_payload["generated"] = today_str
            featured_path.write_text(
                json.dumps(featured_payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8"
            )
            print(
                f"  -> _featured.json ({gu}) 반영: {feat_matched}/{len(feat_complexes)}개 매칭, 월봉 {feat_updates:,}건",
                flush=True,
            )

    if featured_payload is not None:
        all_feat = featured_payload.get("complexes") or []
        tot_matched = sum(1 for c in all_feat if c.get("molit"))
        print(
            f"\n[DONE] 전체 완료! 기존 대표 아파트 {tot_matched}/{len(all_feat)}개 매칭 "
            f"(_featured.json: {featured_path.stat().st_size:,} bytes)",
            flush=True,
        )
    else:
        print("\n[DONE] 전체 완료!", flush=True)


if __name__ == "__main__":
    main()
