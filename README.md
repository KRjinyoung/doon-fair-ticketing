<div align="center">

# DOON

**어디서 누르든, 먼저 누른 사람이 이기는 티켓팅**

KOREN 전국 PoP에서 도착 시각을 찍어 지역 간 지연 격차를 지우고,<br>
3단계 AI로 매크로를 걸러내는 공정 선착순 티켓팅 플랫폼

K-디지털 챌린지: 넷 챌린지 캠프 시즌13 · Team Doon · 은상, 특별상(SK브로드밴드)

![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-0.115-009688?logo=fastapi&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.7-231F20?logo=apachekafka&logoColor=white)
![Docker](https://img.shields.io/badge/Docker%20Compose-2496ED?logo=docker&logoColor=white)

</div>

## Team

| 이름 | 역할 |
|---|---|
| 박진영 | 인프라 · Edge Stamping 및 실측 · 시계 동기화 · 3계층 AI 매크로 방어 |
| 정유진 | 백엔드 · 프론트엔드 |

## Overview

선착순 티켓팅의 원칙은 "먼저 누른 사람이 이긴다"이다. 하지만 실제로는 **어디서, 무엇으로** 눌렀느냐가 승부를 가른다.

### 문제: 선착순이 불공정한 두 가지 이유

| | 판정의 불공정 | 시도의 불공정 |
|---|---|---|
| **원인** | 서버에서 먼 지역의 요청은 늦게 도착한다 | 매크로가 사람보다 빠르고 많이 요청한다 |
| **근거** | 대전이 판교보다 평균 **2.07 ms** 늦고, 같은 순간 클릭 대결에서 대전은 **99번 중 0번** 이겼다 | 예스24 콘서트 6회 예매 요청의 **21%**(4,300만 건)가 매크로로 탐지되었다 (STCLab 발표) |

### 해결: DOON이 하는 일

1. **가까운 PoP에서 시각을 찍는다** — 요청이 도착하면 사용자와 가장 가까운 PoP가 µs 단위로 시각을 먼저 기록한다. 중앙은 PoP 간 시계 차이를 보정한 이 시각으로만 승자를 정하므로, 지역에서 중앙까지 오는 시간은 승부에 영향을 주지 않는다. 시계로도 가를 수 없을 만큼 가까운 요청끼리는 공개된 해시로 추첨한다.
2. **매크로는 3단계로 거른다** — 1차 PoP는 요청 한 건, 2차 중앙은 전국 합산, 3차 서울 AI는 여러 회차의 계정 행동을 본다. AI가 학습한 규칙은 다음 회차부터 1·2차에 자동 적용된다. 탐지는 경쟁할 자격만 정하고 순서는 바꾸지 않는다.
3. **요청 폭주를 버틴다** — 요청은 전국 PoP가 나눠 받고, Kafka가 순간 폭주를 완충하며, 좌석별 수집창과 결제 대기는 Redis에 둔다.

## Demo

Uploading Doon_시연영상_최종.mp4…


판교 PoP 접속 → 로그인(기기 지문 수집) → 예매 클릭 순간 PoP에서 시각 기록 → 요청된 좌석이 전국 PoP에 빨간색으로 전파 → 승자 결제 대기 → 판교·대전 4만 건 부하 테스트와 대시보드

[발표 자료 (PDF)](Doon_최종발표자료.pdf)

## Results

- **지역 격차 실측** — 예매 사이트 5곳에 접속하면 대전이 판교보다 평균 **+2.07 ms**, RIPE Atlas 가정 회선 기준 전남이 수도권보다 **+1.3~3.5 ms** 늦다. ([06](docs/research/06-regional-gap.md))
- **같은 순간 클릭 대결** (실서비스, 99좌석) — 서버 도착순이면 대전 **0/99**, DOON이면 대전 **54/99**. 99좌석 모두 오차 한계 안에서 추첨되었다. ([11](docs/research/11-duel.md))
- **매크로 3단계 방어** (격리 실험판, 18회차) — 4회차부터 봇 6종을 모두 차단하고 사람 오차단은 **0건**. 처음 보는 봇 계정도 AI가 만든 규칙에 첫 요청부터 막히며, 3차 재학습·배포는 약 0.2초 걸린다. ([13](docs/research/13-macro-defense.md))

**한계:** 시간·헤더·기기를 모두 위장하면서 사람의 약 90%보다 빠른 봇은 시간 신호만으로 손 빠른 사람과 가를 수 없어 추가 인증으로 넘겨야 하고, 대리 예매는 범위 밖이다. 사람 쪽 데이터는 시뮬레이터다.

## Architecture

![DOON 네트워크 구성도](docs/report/network/doon_network.png)

### 판정 흐름

1. **사용자 → 가까운 PoP**: 모든 검사보다 먼저 도착 시각을 기록하고 1차 매크로 검사
2. **PoP → Kafka `seat-requests`**: 원본 시각, 시계 보정값, 오차 한계, 신원을 함께 전송
3. **Central**: 2차 검사 후 보정 시각(원본 + 보정값)으로 정렬. 좌석별 수집창이 닫히면 가장 빠른 요청과 오차 한계가 겹치는 요청끼리 추첨
4. **Central → `seat-status` → 모든 PoP**: 결과와 추첨 시드 공개. 승자는 결제 대기, 기한을 넘기면 좌석 반환
5. **PoP → `detection-log` → 서울 AI**: 검사 기록으로 3차 학습
6. **서울 AI → `bot-rules` → PoP·Central**: 차단 목록·규칙·한도 자동 배포

<details>
<summary>구성 요소</summary>

| 구성 요소 | 위치 | 역할 |
|---|---|---|
| [doon.land](https://doon.land) | GitHub Pages ([doon-router](https://github.com/KRjinyoung/doon-router)) | 브라우저 위치로 가장 가까운 PoP 연결 (위치는 서버로 보내지 않음) |
| PoP | 판교 · 대전 | µs 도착 시각 기록 → 시계 보정값·오차 한계 첨부, JWT 로컬 검증, **매크로 1차** |
| chrony | 각 PoP 호스트 | 같은 외부 NTP 기준으로 시계 오차 측정 (5초 주기) |
| Kafka | 판교 | `seat-requests` · `seat-status` · `detection-log` · `bot-rules` |
| Central | 판교 | **매크로 2차** → 보정 시각순 판정 + 동점 추첨 → 결제 대기(좌석 선점 방지), 로그인 |
| Redis | 판교 | 좌석별 수집창, 2차 전국 집계, 결제 대기 |
| PostgreSQL | 판교 | 확정 좌석, 계정, 세션, 서명키 |
| Seoul AI Cloud | 서울 | `detection-log` 수집, **매크로 3차** 학습 → `bot-rules` 배포 |
| Prometheus · Grafana | 판교 | 처리량, 1·2등 시간차, PoP 시계 오차 한계, 추첨·차단 현황 |

</details>

<details>
<summary>매크로 3단계 방어</summary>

| 단계 | 위치 | 보는 범위 | 주요 검사 | 걸리면 |
|---|---|---|---|---|
| 1차 | PoP | 요청 한 건 + 이 PoP 최근 요청 | 위조 토큰, IP·계정·기기 요청 수, User-Agent 등 헤더, AI 차단 목록·규칙 | 403 / 429 |
| 2차 | Central | 전국 PoP 합산 + 중앙 DB | 신원 대조, 기기당 신규 계정 수, 미결제 선점, 전국 요청 수, AI 차단 목록 | 판정 후보에서 제외 |
| 3차 | 서울 AI | 전국 · 여러 회차 | 회차 간 도착 흩어짐 등 계정 행동 → 봇 확률 + 근거 | 직접 막지 않음, 1·2차로 배포 |

3차는 정답 레이블 없이 1·2차가 확실한 사유로 막은 계정을 '봇', 오래된 무사고 계정을 '사람'으로 삼아 학습한다(약한 지도 학습). 새 규칙은 그림자 모드로 먼저 나가 사람을 한 건도 막지 않을 때만 차단으로 승격된다.

</details>

## Docs

- [SYSTEM.md](SYSTEM.md) — 컨테이너 구성, 사용자 흐름, 판정·시각 동기화 상세
- [docs/research/](docs/research/README.md) — 조사·측정·실험 기록 전체 목록

## Quick Start

```bash
git clone git@github.com:KRjinyoung/doon-fair-ticketing.git && cd doon-fair-ticketing
cp .env.example .env    # POSTGRES_PASSWORD, GRAFANA_ADMIN_PASSWORD 채우기
docker compose -f docker-compose.pangyo.yml up -d --build
```

대전 PoP, 시계 보정 수집기, 서울 AI, 동작 모드, 포트, 스크립트, 디렉터리 구조는 [docs/DEPLOY.md](docs/DEPLOY.md)에 있다.
