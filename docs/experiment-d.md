# 실험 D — 장애 조치와 병렬 적용

실험 A–C가 답한 것은 "계획된 컷오버는 761ms에 유실 0행"이었다. README §8의
한계 두 줄이 이 실험의 출발점이다.

- 이 랩은 **계획된 컷오버(switchover)** 입니다. 장애 조치는 동결 단계가 없으므로
  유실 창이 다릅니다.
- **적용 워커 1개(구독당).** 테이블이 6개뿐이라 병렬 적용 이득이 없습니다.
  `max_parallel_apply_workers_per_subscription`의 효과는 따로 재야 합니다.

이 문서의 모든 수치는 **아직 측정 안 함**이다. 스크립트만 추가된 상태이며,
측정값이 나오는 대로 아래 표를 채우고 `scripts/analyze.py`가
`results/<날짜>/summary.json`의 `experiment_d` 키로 합산한다.

## D1 — 장애 조치 (failover): `scripts/exp_d1_failover.py`

계획된 컷오버와 달리 동결·drain이 없다. 게시자를 `pg_ctl -m immediate stop`으로
죽이고, 앱은 같은 멱등키로 계속 재시도한다.

| 단계 | 측정값 | 비고 |
|---|---|---|
| crash → detect | 아직 측정 안 함 | 3회 연속 접속 실패로 감지 |
| detect delay (가정) | 5s (기본값, `LAB_FAILOVER_DETECT_S`) | 측정값이 아니라 운영자 대응 시간 가정 |
| promote | 아직 측정 안 함 | 구독 해제 + 슬롯 분리 |
| 시퀀스 동기화 | 아직 측정 안 함 | **게시자가 죽어서 시퀀스 값을 읽을 수 없다.** 구독자의 `max(id)`에서 `setval`한다 |
| 앱 첫 쓰기 | 아직 측정 안 함 | 재지정 후 첫 커밋 성공까지 |
| 총 중단 (downtime) | 아직 측정 안 함 | crash → 첫 쓰기 성공 |
| 유실 키 | 아직 측정 안 함 | 커밋은 됐는데 복제가 안 된 키 수 |
| 아웃박스 중복 발행 | 아직 측정 안 함 | |

실험 C와의 결정적 차이: C는 살아 있는 게시자에서 시퀀스 `last_value`를 읽는다.
D1에서는 그 값이 사라졌으므로, 구독자 테이블의 `max(id)`가 유일한 안전한
출처다. `setval(max(id), true)`는 다음 값을 `max(id) + 1`로 만들어, 도착한
행과 충돌하지 않는다. 유실된 행의 id가 비는 것은 감수한다 — 그게 장애
조치의 대가이며, 이 실험이 재는 것이다.

복원: 구 게시자는 **정지 상태로 둔다.** 새 프라이머리는 sub1(:15433)이다.
랩을 처음부터 다시 만들려면 `bash scripts/setup_cluster.sh`를 실행한다.
역방향 복제(새 프라이머리 → 구 게시자)는 이 실험의 범위가 아니다.

```bash
python3 scripts/exp_d1_failover.py            # failover_r1, 기본 detect delay 5s
LAB_FAILOVER_DETECT_S=30 python3 scripts/exp_d1_failover.py failover_r1
```

## D2 — 병렬 적용: `scripts/exp_d2_parallel.py`

PG 16에서 답이 다를 수 있는 질문 두 개를 분리했다.

### D2a — 작은 트랜잭션 다수 (paced load)

`parallel = 0 / 2 / 4` × 1,200 TPS, 20초 × 2회. 실험 A의 w8_1200과 같은
모양이다.

| parallel | 실측 TPS | 적용/게시 비율 | 지연 p50 / p95 | 비고 |
|---|---|---|---|---|
| 0 | 아직 측정 안 함 | 아직 측정 안 함 | 아직 측정 안 함 | |
| 2 | 아직 측정 안 함 | 아직 측정 안 함 | 아직 측정 안 함 | |
| 4 | 아직 측정 안 함 | 아직 측정 안 함 | 아직 측정 안 함 | |

가설(측정 전, 검증 대상): 이득이 거의 없을 것이다. 실험 A에서 적용
워커 1개는 초당 1,000–1,100건에서 포화됐고, 병목이 "독립 트랜잭션을
나누는 일"이 아니라 "한 테이블에 몰리는 적용"일 수 있기 때문이다.
이득이 없어도 결과다 — 병렬 적용이 만능이 아니라는 측정이다.

### D2b — 큰 트랜잭션 1개 (streaming = parallel)

10만 행 1트랜잭션, `streaming = parallel`, `logical_decoding_work_mem = 8MB`.
실험 A의 burst 행(streaming off / on)이 기준선이며, D2b는 parallel인 경우만
추가로 잰다. A를 다시 재지 않는다.

| streaming | 첫 행이 보이기까지 | 완전 반영까지 | 비고 |
|---|---|---|---|
| off (실험 A) | 6.5s | 8.1s | 재측정 안 함 |
| on, 8MB (실험 A) | 4.6s | 6.4s | 재측정 안 함 |
| parallel, 8MB | 아직 측정 안 함 | 아직 측정 안 함 | |

동작: `max_parallel_apply_workers_per_subscription`은 구독자 GUC이며
`ALTER SYSTEM` 후 구독자를 재시작해서 적용한다(컨텍스트와 무관하게
재시작은 항상 적용된다). 스트리밍 모드는 구독 옵션(`streaming = off / on /
parallel`)이며 구독을 비활성화한 상태에서 바꾼다. 스크립트는 끝날 때
`parallel = 2, streaming = off, logical_decoding_work_mem = 64MB`로
되돌리고 구독자를 재시작한 뒤 스트림이 비워질 때까지 기다린다.

```bash
python3 scripts/exp_d2_parallel.py          # D2a + D2b
python3 scripts/exp_d2_parallel.py d2a      # paced load만
python3 scripts/exp_d2_parallel.py d2b      # 큰 트랜잭션만
```

## 이 PR에서 하지 않은 것

- **로컬 실행·측정 없음.** 이 PR의 스크립트는 로컬에서 실행하지 않았으므로
  측정값이 없다. 검증은 `scripts/check_lab.py`의 정적 검사와 GitHub Actions
  CI(컴파일·파싱·링크·마스킹 검사)가 대신한다. 숫자가 필요하면 랩에서
  직접 돌리고 원자료를 커밋해야 한다.
- **역방향 복제·자동 장애 조치 없음.** D1은 승격까지만 재고, 구 게시자로의
  복귀나 자동 감지(감지 지연은 5s 가정)는 다루지 않는다.
- **네트워크 변수 없음.** D1·D2도 같은 호스트·localhost 기준이다. RTT가
  있는 환경에서는 유실 창과 지연이 달라진다(README §8).
