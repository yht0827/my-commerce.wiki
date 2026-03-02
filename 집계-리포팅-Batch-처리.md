## 개요
Redis Sorted Set에 누적된 실시간 랭킹 데이터를 주기적으로 DB(`product_ranking`)에 스냅샷으로 저장합니다.
배치는 Spring Batch Chunk 기반으로 구현되어 대량 데이터를 안정적으로 처리하며, Redis 장애 시 DB 데이터로 랭킹을 재구성하는 복구 잡도 포함합니다.

## 배치 잡 구성
| Job | 실행 시각 (KST) | 대상 |
|-----|-----------------|------|
| `dailyRankingJob` | 매일 01:00 | 전일 일간 랭킹 → DB 스냅샷 |
| `weeklyRankingJob` | 매일 02:00 | 최근 7일 ZUNIONSTORE → DB 스냅샷 |
| `monthlyRankingJob` | 매일 03:00 | 최근 30일 ZUNIONSTORE → DB 스냅샷 |
| `dailyRankingRecoveryJob` | 필요 시 수동 | Redis 유실 시 DB 기반 복구 |

### 실행 시각 선정 이유
세 잡은 **순차적 의존 관계**가 있어 시간 간격을 두고 배치했습니다.

```
01:00  dailyRankingJob
         └─ 전일 ranking:daily 키를 DB에 스냅샷 저장

02:00  weeklyRankingJob
         └─ dailyRankingJob 완료 후, 최근 7일 daily 키를 ZUNIONSTORE
            → ranking:weekly 갱신 후 DB 저장

03:00  monthlyRankingJob
         └─ 최근 30일 daily 키를 ZUNIONSTORE
            → ranking:monthly 갱신 후 DB 저장
```

- **01:00**: 자정 이후 일간 이벤트가 대부분 마무리되는 시점. 너무 이르면 막판 이벤트 누락 가능성 있음.
- **02:00**: daily 배치가 완전히 끝난 뒤 weekly ZUNIONSTORE를 수행해야 최신 데이터가 반영됨.
- **03:00**: weekly 완료 후 monthly 집계. 모두 새벽 저트래픽 시간대에 완료.

## Chunk vs Tasklet 선택 이유

| 구분 | Chunk | Tasklet |
|------|-------|---------|
| 처리 방식 | N건씩 나눠 독립 트랜잭션 | 전체를 단일 트랜잭션 |
| 실패 시 | 완료된 Chunk는 보존, 이후부터 재시도 가능 | 전체 롤백 |
| 적합한 경우 | 대량 데이터 반복 처리 | 소규모 단발성 작업 (파일 이동, 상태 변경 등) |

랭킹 집계는 상품 수가 증가해도 안정적으로 처리해야 하고, 중간 실패 시 처음부터 재실행하는 비용을 줄여야 하므로 **Chunk 방식**을 선택했습니다.

```
Reader  → Redis ZSet에서 ZREVRANGEWITHSCORES 상위 N개 읽기
Writer  → product_ranking 테이블 선삭제(DELETE) 후 배치 INSERT
```

- Chunk size: **100**
- 각 Chunk는 독립 트랜잭션 → 중간 실패 시 이미 처리된 Chunk는 보존
- `faultTolerant()` 설정으로 일시적 오류에 유연하게 대응
- `dryRun=true` 파라미터로 실제 반영 없이 예행 검증 가능


## 멱등성 (Idempotency)

Writer 첫 Chunk 진입 시 `deleted` flag를 확인해 해당 `rankType + rankDate` 데이터를 **먼저 DELETE**한 뒤 INSERT합니다. 동일한 JobParameter로 재실행해도 중복 데이터가 생기지 않습니다.

```
1회 실행:  DELETE(0건) → INSERT
재실행:    DELETE(N건) → INSERT  ← 결과 동일
```

## 배치 잡 상세

### dailyRankingJob

```
Reader : ranking:daily:{date} 키에서 상위 topN개 조회
Writer : product_ranking WHERE rank_type='DAILY' AND rank_date={date} 선삭제 → INSERT
```

**JobParameters**

| 파라미터 | 필수 | 기본값 | 설명 |
|----------|------|--------|------|
| `date` | Y | - | 대상 날짜 (yyyy-MM-dd) |
| `topN` | N | 100 | 저장할 상위 N개 |
| `dryRun` | N | false | 예행 여부 |

### weeklyRankingJob / monthlyRankingJob

스케줄러가 배치 Job 실행 전에 **Redis Rolling 집계를 먼저 수행**합니다.

```
[스케줄러]
  1단계: ZUNIONSTORE(최근 7일 / 30일 daily key) → ranking:weekly / ranking:monthly 갱신
  2단계: weeklyRankingJob / monthlyRankingJob 실행
         Reader : ranking:weekly / ranking:monthly 키에서 상위 topN개 조회
         Writer : product_ranking 선삭제 → INSERT
```

**JobParameters**

| 파라미터 | 필수 | 기본값 | 설명 |
|----------|------|--------|------|
| `rankDate` | Y | - | 스냅샷 기준일 (yyyy-MM-dd) |
| `topN` | N | 100 | 저장할 상위 N개 |
| `dryRun` | N | false | 예행 여부 |

### dailyRankingRecoveryJob (복구)

Redis 데이터 유실 시 `product_aggregate`와 주문 이력으로부터 랭킹을 재구성합니다.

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

**JobParameters**

| 파라미터 | 필수 | 기본값 | 설명 |
|----------|------|--------|------|
| `date` | Y | - | 복구 대상 날짜 (yyyy-MM-dd) |
| `topN` | N | 100 | 복구할 상위 N개 |
| `dryRun` | N | false | 예행 여부 |

**실행 방법**

```bash
# 1. dryRun으로 먼저 검증
java -jar commerce-batch.jar \
  --spring.batch.job.name=dailyRankingRecoveryJob \
  date=2026-03-03 topN=100 dryRun=true

# 2. 실제 복구 실행
java -jar commerce-batch.jar \
  --spring.batch.job.name=dailyRankingRecoveryJob \
  date=2026-03-03 topN=100 dryRun=false
```
