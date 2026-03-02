## 1. 개요

조회(VIEW), 좋아요(LIKE), 주문(ORDER) 이벤트에 가중치와 시간 감쇠를 적용해 상품 랭킹을 실시간으로 유지한다.

Redis ZSet을 1차 저장소로, `product_ranking` DB 스냅샷을 Fallback 및 Warmup 소스로 사용한다.

## 2. 전체 흐름

```
[사용자 액션]            [실시간 업데이트]           [조회 요청]
조회 / 좋아요 / 주문
        │
        ▼
  점수 계산 (가중치 × 시간 감쇠)
        │
        ▼
  Redis ZSet ZINCRBY
  ranking:daily:{yyyyMMdd}
        │
        ├── Spring Batch (매일 새벽) ──────────────────────────────────┐
        │   ZUNIONSTORE(7일) → ranking:weekly                          │
        │   ZUNIONSTORE(30일) → ranking:monthly                        │
        │   Redis ZSet → DB product_ranking 스냅샷 저장                │
        │                                                              │
        ▼                                                              ▼
  GET /api/v1/rankings?period=DAILY               [콜드스타트 대응]
        │                                         앱 기동 시 ApplicationRunner
        ├── Redis 조회 성공 → REALTIME 반환        RankingWarmupRunner
        │                                              │
        └── Redis 빈 키 / 장애 → SNAPSHOT Fallback    └── product_ranking DB → Redis ZSet 적재
                                                            (키가 이미 있으면 skip)
```
## 3. 점수 계산

### 3.1 이벤트 가중치

| 이벤트 | 가중치 | 근거 |
|--------|--------|------|
| VIEW   | 0.1    | 낮은 구매 의도 |
| LIKE   | 0.2    | 중간 관심도 |
| ORDER  | 0.6    | 직접적인 구매 전환 |

### 3.2 시간 감쇠 공식

```
score = weight × e^(-0.1 × 경과시간(h))
```

- 경과 시간 0h: 감쇠 없음 (×1.0)
- 경과 시간 10h: 약 37% 감쇠 (×0.368)
- 경과 시간 24h: 약 91% 감쇠 (×0.091)

최신 이벤트일수록 높은 점수를 유지하고, 시간이 지날수록 자연스럽게 점수가 줄어든다.

```java
// RankingScoreCalculator.java
public double applyTimeDecay(double baseScore, LocalDateTime eventTime) {
    long hoursAgo = ChronoUnit.HOURS.between(eventTime, LocalDateTime.now());
    double decayFactor = Math.exp(-0.1 * hoursAgo);
    return baseScore * decayFactor;
}
```

## 4. Redis 키 설계

| 키 패턴 | 예시 | TTL | 설명 |
|---------|------|-----|------|
| `ranking:daily:{yyyyMMdd}` | `ranking:daily:20260303` | 35일 (3,024,000초) | 일간 ZSet. 월간 집계용으로 여유 TTL |
| `ranking:weekly` | `ranking:weekly` | 2일 (172,800초) | 주간 Rolling ZSet. 매일 배치 갱신 |
| `ranking:monthly` | `ranking:monthly` | 2일 (172,800초) | 월간 Rolling ZSet. 매일 배치 갱신 |

> 주간/월간은 Daily ZSet을 `ZUNIONSTORE`로 합산해 매일 덮어쓰는 Rolling 방식으로 유지한다.

## 5. 실시간 업데이트 흐름

```
사용자 액션 발생
  │
  ▼
RankingScoreCalculator.calculateScore(eventType)
  │  → VIEW: 0.1 / LIKE: 0.2 / ORDER: 0.6
  ▼
RankingScoreCalculator.applyTimeDecay(score, eventTime)
  │  → score × e^(-0.1 × hoursAgo)
  ▼
RedisRankingRepository.add(productId, score, date)
  │  → ZINCRBY ranking:daily:{today} score productId
  ▼
Redis ZSet 업데이트 완료
```

## 6. 조회 흐름 (Redis → DB Fallback)

```
GET /api/v1/rankings?period=DAILY&date=20260303
  │
  ▼
RankingQueryService.getRanking()
  │
  ├── Redis ZREVRANGEBYSCORE ranking:daily:{date} 조회
  │     ├── 성공 & 비어있지 않음 → RankingSource.REALTIME 반환
  │     └── 실패 or 빈 키 → warn 로그 후 Fallback
  │
  └── [Fallback] RankingSnapshotRepository.fetchDaily(date)
        → product_ranking DB 조회
        → RankingSource.SNAPSHOT 반환
```

응답의 `source` 필드로 REALTIME / SNAPSHOT 여부를 확인할 수 있다.


## 7. 콜드스타트 대응

### 7.1 문제

앱 재기동 또는 Redis 장애 복구 후 Redis ZSet 키가 비어있으면, 모든 조회 요청이 DB Fallback으로 처리된다.
Fallback은 정확하지만 DB 부하가 증가하고 실시간성이 없다.

### 7.2 해결: RankingWarmupRunner

`ApplicationRunner` 구현체로, **앱 기동 시** 자동으로 product_ranking 스냅샷에서 Redis ZSet을 복원한다.

```
앱 기동
  │
  ▼
RankingWarmupRunner.run()
  │
  ├── warmupDaily(today)
  │     ├── Redis 키 존재 & size > 0 → skip (이미 있음)
  │     ├── DB fetchDaily(today) → empty → skip (스냅샷 없음)
  │     └── DB 스냅샷 → ZINCRBY ranking:daily:{today} + TTL 설정
  │
  ├── warmupWeekly(today)
  │     └── 동일 패턴 (ranking:weekly)
  │
  └── warmupMonthly(today)
        └── 동일 패턴 (ranking:monthly)
```

### 7.3 동작 규칙

| 조건 | 동작 |
|------|------|
| Redis 키 이미 있음 (size > 0) | skip — 중복 적재 방지 |
| DB 스냅샷 없음 | skip + warn 로그 — 정상 (배치 미실행 상태) |
| Redis 장애 | try-catch로 무시 — 앱 기동 차단 없음 |
| 스냅샷 있음 | ZSet 적재 + TTL 설정 → 이후 요청은 REALTIME 처리 |

### 7.4 로그 예시

```
[RankingWarmup] Daily ranking warmed up (key=ranking:daily:20260303, count=100).
[RankingWarmup] Weekly ranking already populated (key=ranking:weekly, size=100), skipping.
[RankingWarmup] Monthly ranking snapshot is empty, skipping.
```
## 8. API

### 랭킹 조회

```
GET /api/v1/rankings?period={period}&date={date}&page={page}&size={size}
X-USER-ID: {userId}
```

| 파라미터 | 필수 | 설명 |
|----------|------|------|
| `period` | 필수 | `DAILY` / `WEEKLY` / `MONTHLY` |
| `date` | 선택 | `yyyyMMdd` 형식. 기본값: 오늘 |
| `page` | 선택 | 0-based. 기본값: 0 |
| `size` | 선택 | 기본값: 10 |

응답 예시:

```json
{
  "data": {
    "items": [
      { "rank": 1, "productId": 101, "score": 12.5 },
      { "rank": 2, "productId": 205, "score": 9.3 }
    ],
    "source": "REALTIME",
    "totalElements": 100,
    "totalPages": 10,
    "page": 0,
    "size": 10
  },
  "success": true
}
```

`source`: `REALTIME` (Redis) 또는 `SNAPSHOT` (DB Fallback)

## 9. Redis 모니터링 명령어

```bash
# 오늘 일간 랭킹 상위 10개 조회
ZREVRANGEBYSCORE ranking:daily:20260303 +inf -inf WITHSCORES LIMIT 0 10

# 주간 랭킹 상위 10개 조회
ZREVRANGE ranking:weekly 0 9 WITHSCORES

# 월간 랭킹 상위 10개 조회
ZREVRANGE ranking:monthly 0 9 WITHSCORES

# 특정 상품의 오늘 순위 확인
ZREVRANK ranking:daily:20260303 {productId}

# 특정 상품의 오늘 점수 확인
ZSCORE ranking:daily:20260303 {productId}

# 일간 ZSet 크기 확인 (Warmup 상태 확인용)
ZCARD ranking:daily:20260303

# TTL 확인
TTL ranking:daily:20260303
TTL ranking:weekly
TTL ranking:monthly
```

## 10. 장애 대응

| 상황 | 대응 |
|------|------|
| Redis 장애 | DB Fallback 자동 전환 (`source: SNAPSHOT`) |
| Redis 복구 후 콜드스타트 | 앱 재기동 시 RankingWarmupRunner 자동 복원 |
| 배치 실패 | 재시도 로직 + 알림 / `dailyRankingRecoveryJob`으로 재집계 |
| 스냅샷 없음 | Redis도 DB도 없으면 빈 페이지 반환 |
