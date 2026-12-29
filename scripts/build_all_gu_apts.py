#!/usr/bin/env python3
"""
서울 25개구 아파트 단지 좌표·세대수 JSON 생성기 (OSM Overpass + index.html 내장 427개 행정동 폴리곤 매핑)
- 기존 서초구.json / 강남구.json (2006~2026 실거래가 백필 완료)은 건드리지 않고 유지
- 나머지 23개구의 data/apts/{구}.json을 생성 (300세대+ 기준, 1,000세대+ 대단지 우선 정렬)
- 내장 대표 37개 단지(_featured.json)와 중복되는 단지는 제외하여 지도 핀 중복 방지
"""

from __future__ import annotations

import datetime as dt
import json
import math
from pathlib import Path
import re
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request

OVERPASS_URLS = [
    "https://overpass-api.de/api/interpreter",
    "https://overpass.kumi.systems/api/interpreter",
    "https://maps.mail.ru/osm/tools/overpass/api/interpreter",
]

OVERPASS_QUERY = """
[out:json][timeout:90];
(
  way["landuse"="residential"]["name"](37.413,126.764,37.702,127.184);
  relation["landuse"="residential"]["name"](37.413,126.764,37.702,127.184);
);
out bb;
""".strip()

EXCLUDE_RE = re.compile(
    r"(마을|단독|다가구|다세대|빌라|원룸|기숙사|관사|사택|학교|대학|공원|시장|병원|교회|성당|"
    r"도서관|박물관|경기장|주차장|공사|철거|재개발구역|정비구역|뉴타운|택지지구|주택지|"
    r"오피스텔|생활형숙박|고시원|연립|타운하우스|전원주택|한옥|청사|군부대|아파트형공장|지식산업)"
)

KEEP_IF_APT_RE = re.compile(r"(아파트|단지|주공|래미안|자이|힐스테이트|푸르지오|롯데캐슬|아이파크|더샵|아크로|디에이치|편한세상|리센츠|엘스|트리지움|헬리오시티|파크리오|트리마제|포레나|위브|센트레빌|스위첸|데시앙|브라운스톤|우성|한신|현대|삼성|대림|두산|쌍용|벽산|극동|신동아|한양|청구|건영|동아|금호|호반|우미|반도|중흥|대우|포스코|SK|GS|한화|삼익|삼호|경남|은마|미성)")


def norm_name(s: str) -> str:
    s = (s or "").strip().lower()
    s = re.sub(r"\s+", "", s)
    s = re.sub(r"[()\[\]·.,\-_/]", "", s)
    s = re.sub(r"(아파트|주상복합)$", "", s)
    return s


def decode_ring(arr: list[int], scale: float) -> list[tuple[float, float]]:
    pts = []
    if len(arr) < 6:
        return pts
    x, y = arr[0], arr[1]
    pts.append((x / scale, y / scale))
    for i in range(2, len(arr) - 1, 2):
        x += arr[i]
        y += arr[i + 1]
        pts.append((x / scale, y / scale))
    return pts


def point_in_ring(lng: float, lat: float, ring: list[tuple[float, float]]) -> bool:
    inside = False
    n = len(ring)
    j = n - 1
    for i in range(n):
        xi, yi = ring[i]
        xj, yj = ring[j]
        if ((yi > lat) != (yj > lat)) and (lng < (xj - xi) * (lat - yi) / ((yj - yi) or 1e-12) + xi):
            inside = not inside
        j = i
    return inside


def load_dong_polygons(index_html_path: Path) -> list[dict]:
    txt = index_html_path.read_text(encoding="utf-8")
    m = re.search(r"const\s+SEOUL_GEO_BUNDLE\s*=\s*(\{.*?\});\n", txt)
    if not m:
        raise RuntimeError("SEOUL_GEO_BUNDLE not found in index.html")
    bundle = json.loads(m.group(1))
    scale = float(bundle.get("scale", 100000))
    dongs = []
    for item in bundle["dongs"]:
        polys = []
        min_lng, max_lng = 999.0, -999.0
        min_lat, max_lat = 999.0, -999.0
        for poly in item["p"]:
            rings = []
            for r in poly:
                pts = decode_ring(r, scale)
                if len(pts) >= 3:
                    rings.append(pts)
                    for x, y in pts:
                        if x < min_lng: min_lng = x
                        if x > max_lng: max_lng = x
                        if y < min_lat: min_lat = y
                        if y > max_lat: max_lat = y
            if rings:
                polys.append(rings)
        if polys:
            dongs.append({
                "gu": item["gu"],
                "dong": item["d"],
                "bbox": (min_lng, min_lat, max_lng, max_lat),
                "polys": polys,
            })
    return dongs


def find_gu_dong(lng: float, lat: float, dongs: list[dict]) -> tuple[str, str] | None:
    for d in dongs:
        min_x, min_y, max_x, max_y = d["bbox"]
        if lng < min_x or lng > max_x or lat < min_y or lat > max_y:
            continue
        for rings in d["polys"]:
            if point_in_ring(lng, lat, rings[0]):
                in_hole = False
                for hole in rings[1:]:
                    if point_in_ring(lng, lat, hole):
                        in_hole = True
                        break
                if not in_hole:
                    return d["gu"], d["dong"]
    return None


def fetch_overpass() -> dict:
    data = urllib.parse.urlencode({"data": OVERPASS_QUERY}).encode("utf-8")
    last_err = None
    for url in OVERPASS_URLS:
        for attempt in range(2):
            try:
                print(f"[OVERPASS] 요청 중: {url} (시도 {attempt + 1})", flush=True)
                req = urllib.request.Request(
                    url,
                    data=data,
                    headers={"User-Agent": "BooChart-AptBuilder/1.0"},
                )
                try:
                    ctx = urllib.request.urlopen(req, timeout=110)
                except urllib.error.URLError as ue:
                    if isinstance(ue.reason, ssl.SSLCertVerificationError) or "CERTIFICATE_VERIFY_FAILED" in str(ue):
                        ctx = urllib.request.urlopen(req, timeout=110, context=ssl._create_unverified_context())
                    else:
                        raise
                with ctx as resp:
                    raw = resp.read()
                parsed = json.loads(raw.decode("utf-8"))
                print(f"[OVERPASS] 성공: elements={len(parsed.get('elements', [])):,}", flush=True)
                return parsed
            except Exception as e:
                last_err = e
                print(f"  [WARN] 실패 ({url}): {e}", flush=True)
                time.sleep(2.0)
    raise RuntimeError(f"Overpass 요청 모두 실패: {last_err}")


def estimate_hh(tags: dict, bounds: dict | None) -> tuple[int, float]:
    area_m2 = 0.0
    if bounds:
        lat_mid = (bounds["minlat"] + bounds["maxlat"]) / 2.0
        h_m = abs(bounds["maxlat"] - bounds["minlat"]) * 111320.0
        w_m = abs(bounds["maxlon"] - bounds["minlon"]) * 111320.0 * math.cos(math.radians(lat_mid))
        area_m2 = h_m * w_m

    for key in ("building:flats", "flats", "apartments", "households", "units"):
        val = str(tags.get(key) or "").strip()
        m = re.search(r"\d+", val)
        if m:
            n = int(m.group(0))
            if 50 <= n <= 15000:
                return n, area_m2

    if area_m2 >= 42000:
        est = int(round(area_m2 / 42.0 / 50.0) * 50)
        return max(1050, min(9500, est)), area_m2
    if area_m2 >= 24000:
        return 1050, area_m2
    if area_m2 >= 9000:
        return 450, area_m2
    return 0, area_m2


def main():
    repo_root = Path(__file__).resolve().parent.parent
    index_path = repo_root / "index.html"
    apts_dir = repo_root / "data" / "apts"
    apts_dir.mkdir(parents=True, exist_ok=True)

    print("[1/4] index.html에서 427개 행정동 폴리곤 로드 중...", flush=True)
    dongs = load_dong_polygons(index_path)
    print(f"  -> {len(dongs)}개 행정동 로드 완료", flush=True)

    featured_keys: set[tuple[str, str]] = set()
    featured_path = apts_dir / "_featured.json"
    if featured_path.exists():
        fp = json.loads(featured_path.read_text(encoding="utf-8"))
        for c in fp.get("complexes") or []:
            gu = c.get("gu") or ""
            for nm in [c.get("name", "")] + list(c.get("aliases") or []):
                kn = norm_name(nm)
                if gu and kn:
                    featured_keys.add((gu, kn))

    print("[2/4] OSM Overpass에서 서울 아파트 단지 조회 중...", flush=True)
    osm = fetch_overpass()

    print("[3/4] 행정동 매핑 및 세대수 필터링 중...", flush=True)
    preserve_gus = {"서초구", "강남구"}
    by_gu: dict[str, dict[str, dict]] = {}

    for el in osm.get("elements", []):
        tags = el.get("tags") or {}
        name = (tags.get("name:ko") or tags.get("name") or "").strip()
        if not name or len(name) < 2:
            continue
        if EXCLUDE_RE.search(name) and not KEEP_IF_APT_RE.search(name):
            continue

        bounds = el.get("bounds")
        center = el.get("center")
        if center and "lat" in center and "lon" in center:
            lat = round(float(center["lat"]), 6)
            lng = round(float(center["lon"]), 6)
        elif bounds and "minlat" in bounds and "maxlat" in bounds:
            lat = round((float(bounds["minlat"]) + float(bounds["maxlat"])) / 2.0, 6)
            lng = round((float(bounds["minlon"]) + float(bounds["maxlon"])) / 2.0, 6)
        else:
            continue

        hh, area_m2 = estimate_hh(tags, bounds)
        if hh < 300:
            continue

        loc = find_gu_dong(lng, lat, dongs)
        if not loc:
            continue
        gu, dong = loc
        if gu in preserve_gus:
            continue

        kn = norm_name(name)
        if not kn or (gu, kn) in featured_keys:
            continue

        yr = 0
        sd = str(tags.get("start_date") or tags.get("year_built") or "").strip()
        ym = re.search(r"(19[6-9]\d|20[0-2]\d)", sd)
        if ym:
            yr = int(ym.group(1))

        rec = {
            "id": f"osm_{el.get('id')}",
            "name": name,
            "dong": dong,
            "lat": lat,
            "lng": lng,
            "hh": hh,
            "yr": yr,
            "major": hh >= 1500,
            "molit": {},
            "_area": area_m2,
        }
        gu_map = by_gu.setdefault(gu, {})
        prev = gu_map.get(kn)
        if not prev or rec["_area"] > prev["_area"]:
            gu_map[kn] = rec

    print("[4/4] 23개구 JSON 저장 중...", flush=True)
    today_str = dt.date.today().strftime("%Y-%m-%d")
    total_all = 0
    total_1000 = 0
    for gu in sorted(by_gu.keys()):
        items = list(by_gu[gu].values())
        items.sort(key=lambda x: (-x["hh"], -x["_area"], x["name"]))
        for it in items:
            it.pop("_area", None)
        cnt_1000 = sum(1 for x in items if x["hh"] >= 1000)
        total_all += len(items)
        total_1000 += cnt_1000
        payload = {
            "gu": gu,
            "generated": today_str,
            "source": "OSM 단지좌표 + 국토부 실거래가 연동 (300세대+ 기준)",
            "complexes": items,
        }
        out_path = apts_dir / f"{gu}.json"
        out_path.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        print(f"  {gu}: 전체 {len(items):3d}개 (1,000세대+ {cnt_1000:2d}개) -> {out_path.name}", flush=True)

    print(f"\n[DONE] 23개구 생성 완료: 총 {total_all:,}개 단지 (1,000세대+ {total_1000:,}개)", flush=True)


if __name__ == "__main__":
    main()
