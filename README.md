# cdc-zero-downtime-lab — PostgreSQL 16.2 논리 복제 CDC · 무중단 컷오버 실측 랩

> 필명 `minidata` · 측정일 2026-12-11 · PostgreSQL 16.2 (Debian build) · 재현 가능한 스크립트 + 원자료 CSV
> 같은 호스트에 게시자 1대(:15432)와 구독자 2대(:15433, :15434)를 띄우고, **부하·중단·컷오버를 실제로 돌려서** 숫자를 뽑았습니다.
> 실험 D(장애 조치·병렬 적용): 2026-12-12 로컬 측정 완료 ([`docs/experiment-d.md`](docs/experiment-d.md))
> 실험 E(PG19 wal_level 무재시작 전환): 하네스만 추가, 아직 측정 안 함 ([`docs/experiment-e.md`](docs/experiment-e.md))

"CDC 붙이면 무중단 전환 된다더라"를 문서가 아니라 내 랩에서 확인한 기록입니다. 모든 수치는 `results/2026-12-11/`의 원자료 CSV에서 나왔고, 그림은 [`docs/cdc-lag-benchmark.svg`](docs/cdc-lag-benchmark.svg) 하나로 정리했습니다.

---

## 결론부터 (측정값)

| 질문 | 실측 |
|---|---|
| 논리 복제 지연은 얼마인가 | 200 TPS에서 **p50 4.7ms / p95 9.9ms**, 1,050 TPS에서 **p50 5.5ms / p95 10.4ms**. 지연은 처리량이 아니라 **구독자 적용 큐의 순간 적체**가 만든다(슬롯 잔량 p95 43KB → 160KB) |
| 구독자가 밀리면 게시자는 어떻게 되나 | 적용이 초당 1,000건을 따라가도 **게시자 커밋 p95는 9–12ms로 평평**하다. 구독자가 죽으면 게시자는 계속 쓰지만 **WAL을 3.3MB/s로 보관**하기 시작한다(30초에 100MB) |
| 슬롯 폭주는 무엇이 막나 | `max_slot_wal_keep_size`는 **디스크를 막고, 슬롯을 잃는다**. 64MB 가드에서 29초 만에 `reserved → unreserved`(safe_wal_size 음수), 16MB 가드에서는 11.5초 만에 슬롯이 `lost` — 그동안 게시자는 **쓰기 오류 0건** |
| 잃은 슬롯은 어떻게 되나 | 복구가 아니라 **재동기화**다. 167만 행을 스키마부터 다시 받는 데 28초(로컬, pg_dump + COPY). 구독자는 처음부터 다시 받는다 |
| 무중단 컷오버는 얼마나 걸리나 | 5회 측정 **총 759–868ms (p50 761ms)**, 그중 잔여 반영(drain)이 599–689ms로 대부분. **유실 0행, 중복 0건, 아웃박스 중복 발행 0건** |
| 단계를 빼면 어떻게 되나 | 읽기전용·drain을 빼면 **4–5행 유실 + 아웃박스 2회 중복 발행**, 시퀀스 동기화를 빼면 **첫 쓰기가 10초 안에 성공하지 못한다**(중복키 671회) |
| 장애 조치(동결 없음)는 얼마나 잃나 | **유실 0건** (2026-12-12 측정). 총 중단 **5,274.9ms**인데 그중 5초는 가정한 감지 대기(`LAB_FAILOVER_DETECT_S`)다. 실제 작업 시간은 약 580ms. 게시자가 죽으면 시퀀스 값을 읽을 수 없어 구독자의 `max(id)`에서 맞춘다 |
| 병렬 적용은 지연을 줄이나 | **설계 부하 1,200 TPS에는 도달하지 못했다** (2026-12-12 측정, 실측 89–218 TPS). 닿은 부하에서는 적용이 따라갔다(적용/게시 비율 0.95–0.98). 큰 트랜잭션은 `streaming = parallel`로 첫 행까지 6.088초 — streaming on(4.6초)보다 빠르지 않았다 |
| PG19에서 wal_level을 재시작 없이 logical로 바꿀 수 있나 | **아직 측정 안 함** — `scripts/exp_e1_wal_level.py` 하네스만 추가됨. 16.2에서는 재시작이 필요하다 |

---

## 1. 랩 구성

```mermaid
flowchart LR
  subgraph APP["애플리케이션 (부하 생성기)"]
    L["쓰기 부하<br/>초당 200 / 500 / 1,200 / 무제한<br/>INSERT 80% · INSERT+UPDATE 15% · INSERT+DELETE 5%"]
    R["아웃박스 릴레이<br/>FOR UPDATE SKIP LOCKED"]
  end

  subgraph P["게시자 :15432"]
    W["shop.orders / order_events<br/>sessions / outbox / hb"]
    PUB["PUBLICATION pub_shop<br/>FOR TABLES IN SCHEMA shop"]
    SLOT[("pg_replication_slots<br/>sub1_slot, sub2_slot")]
  end

  subgraph S1["구독자 A :15433"]
    A1["apply worker"]
    T1["같은 스키마 (pg_dump --schema-only)"]
  end

  subgraph S2["구독자 B :15434"]
    A2["apply worker"]
    T2["같은 스키마"]
  end

  L -->|"WAL"| W
  W --> PUB --> SLOT
  SLOT -->|"pgoutput"| A1 --> T1
  SLOT -->|"pgoutput"| A2 --> T2
  R -->|"상태 갱신"| W
```

| 항목 | 값 |
|---|---|
| 엔진 | PostgreSQL 16.2 (`initdb` / `pg_ctl` / `pg_dump` / `pgbench` 포함 빌드) |
| 노드 | 같은 호스트, 포트만 다름 (15432 / 15433 / 15434) — 네트워크 변수를 빼고 복제 자체의 비용만 본다 |
| 게시자 설정 | `wal_level=logical`, `max_replication_slots=20`, `max_wal_senders=20`, `max_slot_wal_keep_size=-1`(실험 B에서 변경) |
| 구독자 설정 | `max_worker_processes=16`, `max_logical_replication_workers=8`, `max_sync_workers_per_subscription=2` |
| 데이터 | `shop` 스키마 6테이블 — 20만 주문 / 20만 이벤트로 시작, 모든 테이블 PK 보유(`REPLICA IDENTITY DEFAULT`) |
| 출판 | `CREATE PUBLICATION pub_shop FOR TABLES IN SCHEMA shop` (스키마 단위) |
| 부하 | psycopg3 워커 N개, 짧은 트랜잭션, 2KB 비압축 페이로드(TOAST 압축 회피) |
| 지연 계측 | 하트비트 테이블 + 구독자 쪽 `BEFORE INSERT` 트리거(`ENABLE REPLICA TRIGGER`)로 **적용 시각**을 찍어 `commit → applied`만 잰다 |

### 지연을 어떻게 쟀나 (여기서 실수하기 쉽다)

처음에는 구독자에서 `now() - t_send`로 쟀는데, 그 값은 **내가 읽은 시각**이지 적용 시각이 아니라서 폴링 주기(100ms)가 지연에 그대로 섞였습니다. 두 가지를 고쳤습니다.

1. **적용 시각을 행에 찍는다.** 구독자의 `shop.hb`에만 있는 `t_applied` 컬럼을 `BEFORE INSERT` 트리거가 채웁니다. 트리거는 기본적으로 복제 적용 시 **발화하지 않습니다**(apply worker가 `session_replication_role = replica`로 돕니다). `ENABLE REPLICA TRIGGER`로 그때만 발화시켜야 계측이 됩니다.
2. **큐 적체는 바이트로 따로 본다.** `pg_current_wal_insert_lsn() - confirmed_flush_lsn`(슬롯 잔량)을 100ms마다 샘플링합니다. 지연(ms)과 잔량(bytes)은 다른 것을 말해 줍니다.

---

## 2. 실험 A — 부하별 지연과 적용 처리량

고정 레이트로 20초씩, 시나리오당 2회 반복 후 중앙값. 게시자 커밋 수는 생성기가 직접 세고, 구독자 적용량은 `pg_stat_user_tables.n_tup_ins`의 증가분으로 잽니다.

| 시나리오 | 요청 TPS | 실측 TPS | 적용/게시 비율 | 커밋 p50 / p95 | 지연 p50 / p95 / max | 슬롯 잔량 p95 |
|---|---|---|---|---|---|---|
| 2워커 | 200 | **184–200** | 1.00 | 4.7 / 9.0ms | **4.6–4.8 / 8.8–11.0 / 23–832ms** | 33–53KB |
| 4워커 | 500 | **482–500** | 1.00 | 5.1 / 9.2ms | **4.7–5.4 / 9.1–9.5 / 46–837ms** | 65–75KB |
| 8워커 | 1,200 | **1,027–1,082** | 1.00 | 6.1 / 10.1ms | **5.4–5.6 / 9.6–11.3 / 784–837ms** | 147–173KB |
| 16워커 무제한 | — | **814–987** | 0.90–1.01 | 6.8–7.6 / 12–109ms | **6.8–8.9 / 121–672 / 555–878ms** | 184–228KB |

읽는 법:

- **지연의 p50은 5ms 근처에 붙어 있다.** 200 TPS든 1,000 TPS든 p50은 4.6–5.6ms. 논리 복제의 지연은 "처리량에 비례"라기보다 **커밋이 적용 워커에 도착하기까지의 고정 비용 + 큐 대기**입니다.
- **꼬리는 처리량이 만든다.** p95는 9ms에서 121–672ms로 튑니다. 무제한 구간에서는 적용 워커 1개가 1,000건/s 근처에서 포화되어, 잠깐 밀린 큐가 그대로 지연으로 보입니다(슬롯 잔량 p95 228KB).
- **적용 비율 1.00은 "따라간다"는 뜻이지 "여유 있다"는 뜻이 아니다.** 이 랩의 적용 워커는 초당 약 1,000–1,100건에서 한계가 보였습니다. 그 위에서는 p95가 100ms 단위로 벌어집니다.
- 16워커 무제한이 8워커 1,200보다 낮게 나온 것은 이 호스트(4 vCPU, 공유)에서 커밋 지연이 흔들린 탓입니다. **"최대 처리량" 행은 재현성이 가장 낮은 행**으로 봐야 합니다.

### 한 트랜잭션이 클 때 — 전부 아니면 전무

| 실험 | 행 | INSERT 시간 | **첫 행이 보이기까지** | 완전 반영까지 | 스트리밍 |
|---|---|---|---|---|---|
| 10만 행 1트랜잭션 (streaming off) | 100,000 | 2.7s | **6.5s** | 8.1s | 0 |
| 10만 행 1트랜잭션 (streaming on, 64MB) | 100,000 | 3.5s | 5.4s | 7.5s | 0 tx / 0 chunk |
| 10만 행 1트랜잭션 (streaming on, 8MB) | 100,000 | 2.8s | 4.6s | 6.4s | 1 tx / 5 chunk |
| **25초짜리 4만 행 트랜잭션** | 40,000 | 커밋 25.7s | **34.1s (커밋 후 8.4s)** | 34.1s | 0 |

- `logical_decoding_work_mem`(기본 64MB)보다 작은 트랜잭션은 **커밋 전까지 아무것도 보이지 않습니다**. 10만 행(약 20MB WAL)은 8MB로 낮춰야 `pg_stat_replication_slots.stream_txns`가 1로 찍혔습니다.
- 스트리밍을 켜도 **첫 행이 빨라지지는 않았습니다**(4.6–5.4s). 청크 크기가 곧 메모리 예산이라, 첫 청크가 도착하는 시점은 여전히 트랜잭션 후반입니다. 배치 크기를 줄이거나 커밋을 쪼개는 쪽이 지연에는 더 직접적입니다.
- 25초짜리 배치 트랜잭션은 **커밋 후 8.4초**가 더 걸렸습니다. "커밋했다"와 "구독자가 봤다" 사이에 배치 크기만큼의 간격이 생깁니다 — 컷오버 drain이 길어지는 정체가 이것입니다.

![실측 요약](docs/cdc-lag-benchmark.svg)

---

## 3. 실험 B — 구독자가 죽으면 게시자는 무엇을 잃나

구독자 A의 구독을 `DISABLE`하고(적용 중단, 슬롯 유지) 2KB 행으로 계속 씁니다. 측정량은 **슬롯이 붙잡고 있는 WAL**(`current_insert_lsn - restart_lsn`)입니다. `pg_wal` 디렉터리 크기는 재활용 링버퍼라 한계까지 커지기 전에는 변하지 않아 지표로 쓸 수 없습니다.

| 단계 | 조건 | 결과 |
|---|---|---|
| B1 게시 지속 | 가드 없음(`-1`), 30초 | **100.4MB 보관, 3.34MB/s 증가**, 게시 TPS 1,093, **쓰기 오류 0건**, 커밋 p95 12.7ms |
| B2 따라잡기 | 구독자 재개 | **100.4MB를 4.7초에 소화(21.2MB/s)** — 한계 안에서 멈췄으면 재동기화가 필요 없다 |
| B3 가드 작동 | `max_slot_wal_keep_size=64MB`, `max_wal_size=128MB` | **29.4초에 `reserved → unreserved`**, 보관 78.9MB, `safe_wal_size -0.3MB`, 게시 TPS 787, **오류 0건**, 여전히 쓰기 가능 |
| B3' 슬롯 상실 | `max_slot_wal_keep_size=16MB`, `max_wal_size=64MB` | **11.5초에 `lost`**, 게시 TPS 1,146, **오류 0건**, apply worker 사망 |
| B4 잃은 뒤 | 구독자 재개 | 재개 불가 → **스키마부터 재동기화** (167만 행 28초) |

로그가 말해 주는 것:

```
DETAIL:  This slot has been invalidated because it exceeded the maximum reserved size.
```

- **가드는 게시자를 지킵니다.** 슬롯이 `unreserved`/`lost`가 되어도 게시자는 1,146 TPS로 계속 썼고 오류는 0건이었습니다. 디스크가 차는 대신 **구독자의 재개 가능성을 포기**하는 거래입니다.
- **`unreserved`와 `lost`는 다릅니다.** 64MB 가드에서는 슬롯이 `unreserved`가 됐지만 WAL이 아직 지워지지 않아 **재개해서 0.1초에 따라잡았습니다**. 16MB 가드에서는 실제로 지워져 `lost`가 됐고, 이때는 재동기화밖에 없습니다.
- **따라잡기 속도가 방어선입니다.** 21MB/s로 소화하므로, "구독자가 64MB(약 20초 분량) 안에 돌아오면 안전"이라는 문장을 자기 환경 숫자로 쓸 수 있습니다.
- 주의: 슬롯 하나가 WAL을 붙잡아도 `pg_wal`은 `max_wal_size`까지는 그대로입니다. 진짜 디스크 위험은 **보관량이 `max_wal_size`를 넘길 때** 시작됩니다.

---

## 4. 실험 C — 무중단 컷오버 체크리스트를 실제로 검증

앱은 초당 200건으로 `orders` + `outbox`를 한 트랜잭션에 쓰고, 실패하면 **같은 멱등키로 재시도**합니다. 아웃박스 릴레이는 `FOR UPDATE SKIP LOCKED`로 퍼 올려 파일 싱크에 exactly-once로 흘립니다.

### 절차 (스크립트가 하는 일 그대로)

1. **동결** — 게시자에 `ALTER SYSTEM SET default_transaction_read_only=on` + `pg_reload_conf()`. 재시작 없이 **28–53ms** 만에 쓰기가 거부됩니다.
2. **잔여 반영 대기** — 슬롯 잔량이 0이 될 때까지. **599–689ms**.
3. **시퀀스 동기화** — 논리 복제는 **시퀀스를 복제하지 않습니다**. 6개 시퀀스의 `last_value`를 새 프라이머리에 `setval`. **25–34ms**.
4. **승격** — 새 프라이머리에서 `ALTER SUBSCRIPTION ... DISABLE` → `SET (slot_name = NONE)` → `DROP SUBSCRIPTION`. **32–48ms**.
5. **앱 재지정** — 커넥션을 새 포트로. 첫 쓰기 성공까지 **14–28ms**.
6. **검증** — 행 수·멱등키 누락·중복·시퀀스 삽입 테스트.

### 결과 (5회)

| 단계 | p50 | min~max |
|---|---|---|
| 동결 효과 | 49.7ms | 38.7–52.5 |
| 잔여 반영 | **603.3ms** | 598.9–688.5 |
| 시퀀스 동기화 | 31.6ms | 25.2–33.5 |
| 승격 | 38.9ms | 32.3–47.9 |
| 앱 첫 쓰기 | 24.0ms | 13.8–28.4 |
| **총 컷오버** | **761.4ms** | **758.8–868.3** |

- **유실 0행 · 중복 0건 · 아웃박스 중복 발행 0건**, 5회 모두 행 수가 `동결 시점 + 컷오버 후 쓰기`와 정확히 일치했습니다.
- 시간의 79%가 **drain**입니다. drain은 "슬롯 잔량 0"을 기다리는 시간이고, 그 값은 앞 실험의 적용 지연·배치 크기가 결정합니다. 즉 **컷오버 시간을 줄이려면 promote를 튜닝하는 게 아니라 drain을 줄여야** 합니다.

### 단계를 하나씩 빼보면

| 생략한 단계 | 결과 |
|---|---|
| 읽기전용 동결 + drain | **4–5행 유실**, 아웃박스 **2회 중복 발행**, 행 수 불일치 |
| 시퀀스 동기화 | 유실은 0이지만 **첫 쓰기가 10초 안에 성공하지 못함**(`orders_pkey` 중복키 671회) — 시퀀스가 1부터 시작해 기존 id와 충돌 |
| 둘 다 생략 | 유실 5행 + 쓰기 불가 + 아웃박스 중복 1건 |

시퀀스 생략이 특히 위험합니다. **컷오버는 "성공"했는데 서비스는 INSERT만 죽어 있는 상태**가 됩니다. SELECT는 멀쩡하고, 에러는 애플리케이션 쪽에서만 보입니다.

---

## 5. 실험 D — 장애 조치와 병렬 적용 (2026-12-12 측정)

자세한 설계는 [`docs/experiment-d.md`](docs/experiment-d.md)에 있다. 아래
표는 2026-12-12 로컬 측정값이다. 원자료는 `results/2026-12-12/`에 있다.

### D1 — 장애 조치: `scripts/exp_d1_failover.py`

게시자를 `pg_ctl -m immediate stop`으로 죽인다. 동결도, drain도 없다. 앱은
같은 멱등키로 계속 재시도하고, 승격은 구독자가 맡는다.

| 측정 항목 | 값 |
|---|---|
| crash → detect | 304.7ms |
| 총 중단 (downtime, crash → 첫 쓰기 성공) | 5,274.9ms (5초는 가정한 감지 대기, 실제 작업 약 580ms) |
| 유실 키 | 0건 (충돌 전 커밋 키 87개 중) |
| 아웃박스 중복 발행 | 0건 (발행 164건 중) |

실험 C와 다른 점이 하나 있다. C는 살아 있는 게시자에서 시퀀스 `last_value`를
읽지만, D1에서는 게시자가 죽어서 그 값을 읽을 수 없다. 그래서 구독자
테이블의 `max(id)`에서 `setval`한다. 감지부터 승격까지의 대기 시간은
기본값 5초(`LAB_FAILOVER_DETECT_S`)로 가정한 것이지 측정한 것이 아니다.
구 게시자는 정지 상태로 두고, 새 프라이머리는 sub1(:15433)이다. 랩을 처음부터
다시 만들려면 `bash scripts/setup_cluster.sh`를 실행한다.

### D2 — 병렬 적용: `scripts/exp_d2_parallel.py`

`max_parallel_apply_workers_per_subscription`을 0 / 2 / 4로 바꿔가며 잰다.
질문을 둘로 나눴다. D2a는 작은 트랜잭션 다수(1,200 TPS, 실험 A와 같은 모양),
D2b는 큰 트랜잭션 1개(`streaming = parallel`, 10만 행)다. D2a는 이득이 거의
없을 것이라는 가설을 검증하는 실험이다 — 이득이 없어도 결과다.

| 측정 항목 | 값 |
|---|---|
| D2a 지연 p50 / p95 (parallel 0 / 2 / 4) | 0: 93.88 / 128.58ms (r1, r2는 실행 중 멈춰 무효) · 2: 34.23 / 102.94ms (r1), 26.94 / 52.44ms (r2) · 4: 32.54 / 62.28ms (r1), 31.42 / 78.37ms (r2). 단, 설계 부하 1,200 TPS에는 도달하지 못해(실측 89–218 TPS) 이 비교가 설계 부하에서의 답은 아니다 |
| D2b 첫 행이 보이기까지 (streaming = parallel) | 6.088초 (완전 반영 6.514초). streaming on(4.6초)보다 빠르지 않았다 |

스크립트는 끝날 때 `parallel = 2, streaming = off,
logical_decoding_work_mem = 64MB`로 되돌리고 구독자를 재시작한다.

```bash
python3 scripts/exp_d1_failover.py       # 실험 D1 (장애 조치)
python3 scripts/exp_d2_parallel.py       # 실험 D2 (병렬 적용)
```

### 실험 E — PG19 wal_level 무재시작 전환 (하네스만, 아직 측정 안 함)

자세한 설계는 [`docs/experiment-e.md`](docs/experiment-e.md)에 있다.
16.2에서는 `wal_level` 변경에 재시작이 필요하지만, 그 재시작에 드는
유지보수 시간은 이 랩에서 잰 적이 없어 비교표의 시간 칸은 비어 있다.
[`docs/exp-e-measurement-table.md`](docs/exp-e-measurement-table.md)의
PostgreSQL 19 칸도 실행 전까지 비워 둔다. 실험 C의 컷오버 p50 761ms는
`wal_level` 변경 시간이 아니라 컷오버 측정값이라 이 비교와 섞어 쓰지 않는다.

```bash
python3 scripts/exp_e1_wal_level.py       # 실험 E1 (PG19 인스턴스 필요, 아직 측정 안 함)
```

---

## 6. 이 랩에서 확인한 함정 7가지

1. **트리거는 복제 적용 시 발화하지 않는다.** apply worker가 `session_replication_role = replica`로 돌기 때문. 계측·감사 트리거를 구독자에 달았다면 `ENABLE REPLICA TRIGGER`가 필요하다.
2. **시퀀스는 복제되지 않는다.** 스키마를 덤프해 만들면 시퀀스는 1부터 시작한다. 컷오버 때 `setval`이 없으면 INSERT가 죽는다.
3. **`pg_wal` 크기는 지표가 아니다.** 재활용 링버퍼라서 한계까지 커지기 전엔 그대로다. `restart_lsn`과의 차이를 봐야 한다.
4. **슬롯 invalidation은 "제거가 필요할 때" 일어난다.** `max_slot_wal_keep_size`를 넘겨도 즉시 죽지 않고 `unreserved`가 되며, 실제 WAL 제거가 그 지점을 지나야 `lost`가 된다.
5. **`unreserved`는 재개 가능, `lost`는 재동기화.** 두 상태를 같은 "죽었다"로 보면 복구 계획이 틀린다.
6. **비압축 페이로드를 써야 WAL 숫자가 의미 있다.** `repeat('x', 2048)`은 TOAST가 압축해 버려 WAL이 1/8로 줄어든다.
7. **큰 트랜잭션은 커밋 전까지 아무것도 안 보인다.** 배치 100만 행짜리 작업을 CDC로 넘기면 그 배치의 지연은 "배치 시간 + 디코딩 시간"이다.

---

## 7. 재현

```bash
# 0) PostgreSQL 16.2 바이너리 (서버 바이너리가 없는 환경)
python3 -m pip install -r requirements.txt   # psycopg[binary] + pgserver
export PG_BIN=$(python3 -c "import pgserver,os;print(os.path.dirname(pgserver.__file__)+'/pginstall/bin')")
$PG_BIN/postgres --version        # postgres (PostgreSQL) 16.2

# 1) 3노드 구성 + 20만/20만 시드 + 구독 2개
bash scripts/setup_cluster.sh

# 2) 실험 A (부하별 지연) / B (슬롯 적체) / C (컷오버 5회 + 생략 3종)
python3 scripts/exp_a_lag.py            # 4 시나리오 × 2회 + 배치/장기 트랜잭션
python3 scripts/exp_b_slot.py           # B1~B4
python3 scripts/exp_b2_invalidate.py    # 슬롯 lost 강제
python3 scripts/exp_c_cutover.py safe_r1:safe safe_r2:safe ... nofreeze_r1:nofreeze
python3 scripts/exp_d1_failover.py       # 실험 D1 (장애 조치, 2026-12-12 측정)
python3 scripts/exp_d2_parallel.py       # 실험 D2 (병렬 적용, 2026-12-12 측정)
python3 scripts/exp_e1_wal_level.py       # 실험 E1 (PG19 인스턴스 필요, 아직 측정 안 함)

# 3) 요약 + 그림
python3 scripts/analyze.py              # results/<날짜>/summary.json, docs/cdc-lag-benchmark.svg
python3 scripts/check_lab.py            # 정적 검사 (컴파일·파싱·링크·마스킹, PG 불필요)

# 4) 정리
bash scripts/stop_cluster.sh            # 데이터 디렉터리는 run/ (git 무시)
```

- `LAB_ROOT`, `LAB_OUT`, `PG_BIN` 환경변수로 경로를 바꿉니다. 결과 파일에는 절대경로가 남지 않습니다.
- 데이터 디렉터리(`run/`)는 커밋하지 않습니다. 원자료 CSV/JSON과 재현 스크립트만 저장소에 들어 있습니다.

## 8. 한계 (숫자를 인용할 때 같이 말해야 하는 것)

- **같은 호스트, localhost.** 링크 RTT가 0에 가깝습니다. 실제 구간에서는 `RTT × 커밋 레이트`만큼 지연과 유실 창이 커집니다.
- **4 vCPU 공유 호스트.** 커밋 p99가 100ms 단위로 튀는 구간이 있었고, "무제한" 시나리오가 가장 재현성이 낮습니다. 표의 범위가 그 흔적입니다.
- **적용 워커 1개(구독당).** 테이블이 6개뿐이라 병렬 적용 이득이 없습니다. 효과는 실험 D2(`scripts/exp_d2_parallel.py`)로 쟀다. 다만 설계 부하 1,200 TPS에는 도달하지 못했다(§5).
- **PG 16 기준.** 시퀀스 비복제, `disable_on_error` 부재 등은 17 이후와 다릅니다.
- 이 랩은 **계획된 컷오버(switchover)** 입니다. 장애 조치는 동결 단계가 없으므로 유실 창이 다릅니다. 장애 조치는 실험 D1(`scripts/exp_d1_failover.py`)로 쟀다. 총 중단 5,274.9ms(5초는 가정한 감지 대기), 유실 0건(§5).
- **실험 D는 2026-12-12에 쟀다.** D1·D2 모두 로컬에서 실행했다. 단, 실행 호스트가 공유 CPU 1.5개 VM이라 설계 부하에 도달하지 못했고, 체크포인트 쓰기가 한 번은 269.8초까지 걸렸다. D2a의 1,200 TPS 비교는 더 큰 호스트에서 다시 재야 한다. 원자료는 `results/2026-12-12/`에 있다.
- **실험 E는 하네스만 있다.** PG19 인스턴스를 띄우지 않았으므로 측정값이 없다. 16.2의 `wal_level` 변경 재시작 시간도 이 랩에서 잰 적이 없어 비교표의 시간 칸은 비어 있다.

## 9. 디렉터리

```
cdc-zero-downtime-lab/
├── README.md
├── requirements.txt               psycopg[binary] + pgserver
├── .github/workflows/ci.yml      정적 검사 (컴파일·파싱·링크·마스킹)
├── LICENSE                       MIT
├── docs/cdc-lag-benchmark.svg    실측 3패널 차트
├── docs/experiment-d.md          실험 D 설계 (2026-12-12 측정)
├── docs/experiment-e.md          실험 E 설계 (아직 측정 안 함)
├── docs/exp-e-measurement-table.md  실험 E 측정표 (PG19 결과 칸 비어 있음)
├── scripts/
│   ├── env.sh                    PG_BIN / LAB_ROOT / 포트 (PG_BIN을 PATH 앞에 둠)
│   ├── setup_cluster.sh          3노드 initdb + 시드 + 구독
│   ├── start_cluster.sh  stop_cluster.sh
│   ├── bootstrap.sql             스키마 · 출판 · 권한
│   ├── labcfg.py                 접속/계측 헬퍼 (슬롯, WAL, pct)
│   ├── workload.py               레이트 제어 DML + 하트비트 (앱/릴레이 포함)
│   ├── exp_a_lag.py              실험 A
│   ├── exp_b_slot.py             실험 B (B1~B4)
│   ├── exp_b2_invalidate.py      실험 B' (슬롯 lost 강제)
│   ├── exp_c_cutover.py          실험 C (안전/생략 모드)
│   ├── exp_d1_failover.py        실험 D1 (장애 조치, 2026-12-12 측정)
│   ├── exp_d2_parallel.py        실험 D2 (병렬 적용, 2026-12-12 측정)
│   ├── exp_e1_wal_level.py       실험 E1 (PG19 wal_level, 아직 측정 안 함)
│   ├── rebuild_subscriber.py     컷오버 후 재동기화
│   ├── check_lab.py              정적 검사 (PG 불필요)
│   └── analyze.py                summary.json + SVG
└── results/2026-12-11/           원자료 CSV/JSON (마스킹된 경로)
```

## 10. 라이선스

MIT — [`LICENSE`](LICENSE). 수치를 인용할 때는 측정 환경(§8)을 함께 적어 주세요.
