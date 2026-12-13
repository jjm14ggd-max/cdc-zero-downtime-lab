# 실험 E 측정표 — PG19 wal_level 무재시작 전환 vs 16.2

실험 E1(`scripts/exp_e1_wal_level.py`)의 결과 기록이다. 2026-12-13 로컬
실행으로 2라운드(e1_r1, e1_r2)를 측정했다. 환경: PostgreSQL 19.0
(Ubuntu 19.0-2.pgdg24.04+1, PGDG apt 설치), 로컬 VM, 포트 15440,
원자료 `results/2026-12-13/e1_wal_level_e1_r1.json`·`e1_wal_level_e1_r2.json`
및 `e1_events_*.csv`. 실행하지 않은 결과 숫자는 채우지 않는다.

비교 항목과 단위를 먼저 고정한다. 실험 C의 확인된 수치(컷오버 p50 761ms,
유실 0행)는 `wal_level` 변경 재시작 시간과 다른 측정이므로 이 표에 섞어
쓰지 않는다. 16.2의 재시작 소요 시간도 이 랩에서 잰 적이 없어 빈칸이다.

## 전환 결과

| 측정 항목 | 단위 | PostgreSQL 16.2 (기준선) | PostgreSQL 19 (E1) |
|---|---|---|---|
| `wal_level` 변경 시 재시작 필요 여부 | 여부 | 필요 (문서상 동작) | **필요** — e1_r1·e1_r2 모두 `restart_required` (2026-12-13) |
| 변경 요청 (`ALTER SYSTEM` + reload) 소요 시간 | ms | 아직 측정 안 함 | ALTER 1.2ms + reload 0.3ms (r1), ALTER 0.9ms + reload 0.3ms (r2) |
| `pending_restart` 해소 여부 | 여부 | 아직 측정 안 함 | **해소 안 됨** — reload 후 30초 폴링에도 `pending_restart=True` 유지 (r1·r2) |
| 논리 슬롯 생성 검증 (`pgoutput`) | 성공/실패 | 아직 측정 안 함 | 미수행 — 전제 조건(`pending_restart` 없음) 미충족으로 슬롯 테스트 건너뜀 (`slot_test_ok=null`, r1·r2) |
| 실행 중 서버 재시작 발생 여부 | 여부 | 아직 측정 안 함 | 없음 — `pg_postmaster_start_time()` 동일 (r1·r2) |
| 판정 (`no_restart_change` / `restart_required` / `inconclusive`) | 판정 | 아직 측정 안 함 | **`restart_required`** (r1·r2) |
| 원래 값으로 복원 소요 시간 | ms | 아직 측정 안 함 | 1.3ms (r1), 1.4ms (r2) — 복원 직후 읽은 `pending_restart`는 True였으나, reload 처리 후 사후 확인에서 False로 해소됨 |

## 유지보수 시간 비교 (이 표가 답하려는 것)

| 항목 | 단위 | PostgreSQL 16.2 | PostgreSQL 19 (E1) |
|---|---|---|---|
| `wal_level`을 `logical`로 바꾸는 데 필요한 유지보수 시간 (재시작 포함) | ms | 아직 측정 안 함 | 아직 측정 안 함 — E1은 재시작을 수행하지 않아 재시작 소요 시간을 재지 않음. PG19에서도 재시작이 필요하다는 것만 확인됨 |
| 전환 중 쓰기 중단 시간 | ms | 아직 측정 안 함 | 아직 측정 안 함 — 재시작 미수행으로 측정 불가 |

## 기록 규칙

- 측정 라운드마다 `results/<날짜>/e1_wal_level_<라운드>.json` 원자료를
  남기고, 이 표는 그 원자료에서 옮겨 적는다. 원자료 없는 숫자는 적지
  않는다.
- `restart_required`가 나오면 실패가 아니라 결과다. "PG19에서도 재시작이
  필요하다"는 한 줄 결론으로 기록한다.
- 서버 버전(`SELECT version()`)과 실행 환경(PG19 바이너리 출처, 포트)은
  결과 JSON에 함께 남긴다.
- 2026-12-13 측정 과정 기록: 첫 실행 시도가 복원 단계의 `ALTER SYSTEM`
  바인드 파라미터 사용 버그(`ALTER SYSTEM SET wal_level = $1` 구문 오류)로
  중단돼 결과 JSON이 남지 않았다. 스크립트를 수정(허용값 검증 후 리터럴
  삽입)하고 e1_r1을 다시 돌렸다. e1_r1의 `wal_before.pending_restart=True`는
  중단된 첫 시도에서 남긴 `auto.conf` 값 때문이다. 깨끗한 상태에서 확인하려고
  e1_r2를 추가로 돌렸고, `wal_before.pending_restart=False`에서도 같은
  `restart_required`가 나왔다. 결론은 두 라운드 모두 동일하다.
- `wal_restored.pending_restart`는 복원 직후 즉시 읽은 값이라 reload 처리
  전이라 True로 보일 수 있다. 두 라운드 모두 사후 확인에서 False로 해소됨을
  확인했다. 서버는 측정 내내 재시작되지 않았다.
