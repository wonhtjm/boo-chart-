# 富차트 (서울 부동산 실거래가 지도 · 차트)

국토교통부 실거래가 공개시스템 확정 원본 기반의 서울 25개 자치구 히트맵 및 캔들 차트 웹 앱입니다.

## 저장소 폴더 구조

새 GitHub 저장소(예: `boo-chart`)에 아래와 같이 배치해 업로드하세요.

```text
boo-chart/
├── index.html                        # 부차트 메인 앱 (단독 실행 가능)
├── README.md                         # 이 안내 문서
├── scripts/
│   └── fetch_molit.py                # 국토부 Open API 자동 수집기
└── .github/
    └── workflows/
        └── update_molit.yml          # 매일 오전 7시(KST) 자동 갱신 워크플로우
```

## 3단계 배포 방법 (GitHub + Cloudflare Pages)

1. **GitHub 새 저장소 업로드**
   - GitHub에 새 저장소(`boo-chart`)를 생성하고 위 폴더 구조대로 파일을 올립니다.
2. **GitHub Secrets에 국토부 API 키 등록**
   - 저장소 `Settings → Secrets and variables → Actions → New repository secret`
   - Name: `MOLIT_API_KEY`
   - Secret: 공공데이터포털에서 발급받은 인증키 붙여넣기
   - `Actions` 탭에서 `Update MOLIT Seoul Real-Estate Data` → **Run workflow**를 한 번 수동 실행하면 `data/molit_seoul_live.json`이 자동 생성됩니다.
3. **Cloudflare Pages 연결**
   - Cloudflare 대시보드 → `Workers & Pages → Create → Pages → Connect to Git`
   - `boo-chart` 저장소 선택
   - Build command: *(비워둠)* / Build output directory: `/` → **Save and Deploy**
   - 이후 매일 오전 7시 GitHub Actions가 최신 국토부 데이터를 커밋할 때마다 Cloudflare Pages가 자동으로 재배포됩니다.
