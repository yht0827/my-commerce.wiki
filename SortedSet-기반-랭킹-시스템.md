# SortedSet 기반 랭킹 시스템

## 개요

실시간 상품 랭킹을 Redis Sorted Set으로 구현한 하이브리드 랭킹 시스템입니다.
이벤트 발생 시 Redis에 즉시 반영하고, Spring Batch로 주기적으로 DB에 스냅샷을 저장합니다.
Redis 장애 시에는 DB 스냅샷으로 자동 fallback되어 서비스 중단 없이 랭킹 조회가 가능합니다.

---

## 시스템 흐름

```
좋아요 / 조회 / 주문
        │
        ▼
RankingRealtimeUpdateService
  └─ ZINCRBY ranking:daily:{date} {score} {productId}
        │
        ├──── Redis Sorted Set (실시간 조회)
        │       ranking:daily:{yyyyMMdd}
        │       ranking:weekly
        │       ranking:monthly
        │
        └──── Spring Batch (매일 새벽)
                └─ product_ranking (DB 스냅샷)
                        │
                        └──── Redis 장애 시 Fallback
```

## 점수 계산

### 이벤트별 가중치

| 이벤트 | 가중치 | 설명 |
|--------|--------|------|
| `VIEW` | 0.1 | 상품 조회 |
| `LIKE` | 0.2 | 좋아요 등록/취소 |
| `ORDER` | 0.6 | 주문 확정(CONFIRMED) |

### 시간 감쇠

최신 이벤트가 순위에 더 크게 반영되도록 지수 감쇠를 적용합니다.

```
점수 = baseScore × e^(-0.1 × 경과시간(시간))
```

| 경과 시간 | 잔여 점수 |
|-----------|-----------|
| 0시간 | 100% |
| 24시간 | 약 9% |
| 7일 | ≈ 0% |

---

## Redis 키 설계

### 키 구조

```
ranking:daily:{yyyyMMdd}   # 일간 (날짜별 독립 키)
ranking:weekly             # 주간 (배치가 주기적으로 갱신)
ranking:monthly            # 월간 (배치가 주기적으로 갱신)
```

### TTL 정책

| 키 | TTL | 비고 |
|----|-----|------|
| `daily` | 3,024,000초 (약 35일) | 과거 일자 조회를 위해 장기 보관 |
| `weekly` | 172,800초 (2일) | 배치 실행 주기보다 여유 있게 설정 |
| `monthly` | 172,800초 (2일) | 동일 |

---

## 실시간 업데이트 흐름

### 이벤트 → Redis 반영

```
상품 조회  →  incrementView(productId, now)   →  ZINCRBY +0.1
좋아요     →  incrementLike(productId, now)   →  ZINCRBY +0.2
좋아요취소 →  decrementLike(productId, now)   →  ZINCRBY -0.2
주문확정   →  incrementOrder(productId, now)  →  ZINCRBY +0.6
```



## 조회 흐름 (Redis → DB Fallback)

```java
private RankingPageData getDaily(LocalDate date, Pageable pageable) {
    try {
        Page<RankingItem> page = redisRankingRepository.fetchDaily(date, pageable);
        if (page != null && !page.isEmpty()) {
            return new RankingPageData(page, RankingSource.REALTIME);
        }
    } catch (Exception e) {
        log.warn("Daily ranking Redis 조회 실패 - date={}", date, e);
    }

    // Redis 장애 또는 데이터 없음 → DB 스냅샷으로 fallback
    Page<RankingItem> snapshot = rankingSnapshotRepository.fetchDaily(date, pageable);
    return new RankingPageData(snapshot, RankingSource.SNAPSHOT);
}
```

응답의 `source` 필드로 `REALTIME` / `SNAPSHOT` 구분 가능합니다.

---

## API

```
GET /api/v1/rankings
```

| 파라미터 | 타입 | 기본값 | 설명 |
|----------|------|--------|------|
| `type` | String | `DAILY` | `DAILY` / `WEEKLY` / `MONTHLY` |
| `date` | yyyyMMdd | 오늘 | 조회 기준 날짜 |
| `page` | Integer | `0` | 페이지 번호 |
| `size` | Integer | `10` | 페이지 크기 |

```bash
# 오늘 일간 랭킹
curl "http://localhost:8080/api/v1/rankings?type=DAILY&page=0&size=10"

# 특정 날짜 일간 랭킹
curl "http://localhost:8080/api/v1/rankings?type=DAILY&date=20260301&page=0&size=10"

# 주간 / 월간
curl "http://localhost:8080/api/v1/rankings?type=WEEKLY"
curl "http://localhost:8080/api/v1/rankings?type=MONTHLY"
```

---

## Redis 모니터링

```bash
# 일간 랭킹 상위 10개 (점수 포함)
ZREVRANGEBYSCORE ranking:daily:20260301 +inf -inf WITHSCORES LIMIT 0 10

# 특정 상품 순위 조회
ZREVRANK ranking:daily:20260301 {productId}

# TTL 확인
TTL ranking:daily:20260301
```
