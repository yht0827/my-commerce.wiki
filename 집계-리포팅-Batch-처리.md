
## 개요

Redis Sorted Set에 누적된 실시간 랭킹 데이터를 주기적으로 DB(`product_ranking`)에 스냅샷으로 저장합니다.
배치는 Spring Batch Chunk 기반으로 구현되어 대량 데이터를 안정적으로 처리하며,
Redis 장애 시 DB 데이터로 랭킹을 재구성하는 복구 잡도 포함합니다.

---

## 배치 잡 구성

| Job | 실행 시각 | 대상 |
|-----|-----------|------|
| `dailyRankingJob` | 매일 01:00 | 전일 일간 랭킹 스냅샷 |
| `weeklyRankingJob` | 매일 02:00 | 최근 7일 주간 랭킹 스냅샷 |
| `monthlyRankingJob` | 매일 03:00 | 최근 30일 월간 랭킹 스냅샷 |
| `dailyRankingRecoveryJob` | 필요 시 수동 | Redis 유실 시 DB 기반 복구 |

---

## Chunk 기반 처리 구조

```
Reader  → Redis Sorted Set에서 ZREVRANGEWITHSCORES 상위 N개 읽기
Writer  → product_ranking 테이블 선삭제(DELETE) 후 배치 INSERT
```

- Chunk size: **100**
- 각 Chunk는 독립 트랜잭션 → 중간 실패 시 이미 처리된 Chunk는 보존
- `faultTolerant()` 설정으로 일시적 오류에 유연하게 대응
- `dryRun=true` 파라미터로 실제 반영 없이 예행 검증 가능

---

## 배치 잡 상세

### dailyRankingJob

```
Reader : ranking:daily:{date} 키에서 상위 topN개 조회
Writer : product_ranking WHERE rank_type='DAILY' AND rank_date={date} 선삭제 → INSERT
```

**JobParameters**

| 파라미터 | 필수 | 기본값 | 설명 |
|----------|------|--------|------|
| `date` | Y | - | 대상 날짜 (yyyyMMdd) |
| `topN` | N | 100 | 저장할 상위 N개 |
| `dryRun` | N | false | 예행 여부 |

---

### weeklyRankingJob / monthlyRankingJob

```
Reader : ranking:weekly / ranking:monthly 키에서 상위 topN개 조회
Writer : product_ranking 선삭제 → INSERT
```

**JobParameters**

| 파라미터 | 필수 | 기본값 | 설명 |
|----------|------|--------|------|
| `rankDate` | Y | - | 스냅샷 기준일 (yyyyMMdd) |
| `topN` | N | 100 | 저장할 상위 N개 |
| `dryRun` | N | false | 예행 여부 |

---

### dailyRankingRecoveryJob (복구)

Redis 데이터 유실 시 `product_aggregate`와 주문 이력로부터 랭킹을 재구성합니다.

**복구 프로세스**

```
1. DB에서 가중치 점수 재계산 (product_aggregate + order_items 조인)
2. Redis daily key 재구성 (ZADD)
3. product_ranking 스냅샷 재구성 (DELETE → INSERT)
```

**복구 쿼리**

```sql
SELECT pa.product_id,
       (pa.like_count * 0.2) + (pa.view_count * 0.1) +
       (COALESCE(ord.order_count, 0) * 0.6) AS weighted_score
FROM product_aggregate pa
LEFT JOIN (
    SELECT oi.product_id, COUNT(*) AS order_count
    FROM order_items oi
    JOIN orders o ON o.order_number = oi.order_id
    WHERE o.status = 'CONFIRMED'
      AND o.created_at >= :startAt   -- KST 기준일을 UTC로 변환
      AND o.created_at < :endAt
    GROUP BY oi.product_id
) ord ON ord.product_id = pa.product_id
ORDER BY weighted_score DESC
LIMIT :topN
```

---

## 운영 가이드

### 배치 수동 실행

```bash
# 일간 랭킹 스냅샷
java -jar commerce-batch.jar --job.name=dailyRankingJob \
  date=20260301 topN=100

# 주간 랭킹 스냅샷
java -jar commerce-batch.jar --job.name=weeklyRankingJob \
  rankDate=20260301 topN=100

# 월간 랭킹 스냅샷
java -jar commerce-batch.jar --job.name=monthlyRankingJob \
  rankDate=20260301 topN=100
```

### Redis 복구 실행

```bash
# 1단계: 예행 검증 (실제 반영 없음)
java -jar commerce-batch.jar --job.name=dailyRankingRecoveryJob \
  date=20260301 topN=100 dryRun=true

# 2단계: 실제 복구
java -jar commerce-batch.jar --job.name=dailyRankingRecoveryJob \
  date=20260301 topN=100 dryRun=false
```

### 스냅샷 확인 쿼리

```sql
-- 일간 스냅샷 상위 10개
SELECT rank_position, product_id, score
FROM product_ranking
WHERE rank_type = 'DAILY' AND rank_date = '2026-03-01'
ORDER BY rank_position
LIMIT 10;

-- 배치 적재 현황
SELECT rank_type, rank_date, COUNT(*) AS count
FROM product_ranking
GROUP BY rank_type, rank_date
ORDER BY rank_date DESC;
```
