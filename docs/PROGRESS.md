# 진행 상황

마지막 갱신: 2026-11-30 (2단계 15번 진행 중)

## 진행률

| 기준 | 진행률 |
|---|---|
| 전체 로드맵 22개 항목 중 완료 | 14개 (약 64%) |
| 1단계(단일 노드, psql 접속까지) 13개 중 완료 | 13개 (100%) |
| 2단계(복제와 백업, 14~18번) 5개 중 완료 | 1개 (20%) |
| 작업량 가중 추정 (전체) | 약 57% (15번 약 92% 반영) |

남은 큰 덩어리: 2단계 나머지(복제·전환·fencing)와 3단계(공유 스토리지 다중 reader).

## 완료한 단계

| 단계 | 내용 | 주요 커밋 |
|---|---|---|
| 1-1 | 디스크 매니저 + 페이지 포맷: aligned buffer, 페이지 헤더, slotted page, CRC32C 체크섬, 파일 접근 trait(fencing 토큰), O_DIRECT 로컬 백엔드, DiskManager | `9b86420`..`ca7a42f` |
| 1-2 | 버퍼 풀: 파티션 매핑, PinGuard/PageRef/PageMut, clock-sweep(PG give-up 규칙), 복사 후 체크섬 flush, FlushControl, extend/flush/drop | `e561e5a`..`ad98a09` |
| 1-3 | Heap + 튜플: 데이터 타입과 varlena, 35B 튜플 헤더(64비트 xid, cmin/cmax 분리), null bitmap, heap insert/fetch/delete/update/scan, 기회적 hint bit | `b65d811`..`48e6358` |
| 1-4 | B+Tree: memcomparable 키 + TID 접미사, Lehman-Yao(right-link, high key), split/루트 split, 90:10, 범위 스캔, 삭제, 동시성 테스트 | `6fb5b00`..`9a805ec` |
| 2-14 | WAL 아카이브 + 백업 + PITR: 세그먼트 전환(SWITCH, pg_switch_wal), 커밋 시각 기록, control v2(백업 끝, 복구 요청), 아카이브 디렉터리와 archiver 스레드(내용 비교로 충돌 검출, r17), 아카이브 복구(목표 LSN/xid/시각/끝, 일관 지점, 새 timeline 분기), 서버 쪽 베이스 백업(tidemark_base_backup), `tidemark restore`, 이름 변경(mydb → Tidemark, r18), 바이너리 PITR 통합 테스트 | `0fc3c57`..(이 커밋) |
| 1-13 | 서버: 설정(tidemark.conf, -c, 단위, 검증), pgwire 코덱만 쓰는 동기 프로토콜 루프(세션당 스레드, startup/SSL 거절/3.0 협상/trust, simple query, extended query 텍스트·바이너리·max_rows, Sync까지 오류 복구), allowed_clients·max_connections, SET/SHOW/RESET, version()/current_user 등, pg_stat_activity·pg_locks, 파라미터 리터럴 치환과 Describe, `tidemark initdb/server` 바이너리, SIGTERM 종료(57P01 + 체크포인트), 자체 stderr 로그, 통합 테스트(자체 클라이언트, 바이너리, 실제 psql) | `b83878a`..(이 커밋) |
| 1-12 | 테이블 통계 + autovacuum: stats 모듈(메모리 카운터, 트랜잭션 종료 시 pgstat 규칙으로 반영, 시스템 테이블 포함), prune의 live/recently dead 집계, SQL VACUUM [테이블](25001, 테이블별 트랜잭션), autovacuum 스레드(50 + 0.2 × live 임계식, lock 즉시 실패 시 건너뜀, 삭제된 테이블 통계 정리), pg_stat_user_tables 가상 뷰, 동시 DML + 크래시 통합 테스트 | `ee55ba0`..`4206b10` |
| 1-11 | 키 잠금 + FOREIGN KEY: lock manager의 Key 태그(상한, 53200), sys_constraint FK 컬럼, 참조 unique 인덱스 해석·컬럼 순서·타입 호환, 참조되는 테이블/인덱스 DROP 거부, Writer(제약·인덱스·FK 일원화), 자식 Share/부모 Exclusive 키 잠금과 검사(RC 최신 상태, SI 직렬화 오류), CASCADE/SET NULL/SET DEFAULT(재귀, 동시 갱신 추적), foreign_keys.slt | `e05041c`..`79b7d1b` |
| 1-10 | 제약조건: sys_constraint, attdefault, CREATE TABLE의 컬럼/테이블 제약(PK=unique 인덱스+NOT NULL, UNIQUE, CHECK 텍스트 저장 후 재바인딩), PG 제약 이름 규칙, NOT NULL→CHECK(이름 순)→인덱스 순서의 검사(EPQ 재계산 행 포함), DEFAULT(키워드, DEFAULT VALUES), 제약 인덱스 DROP 거부, constraints.slt | `f5c0dfb`..(이 커밋) |
| 1-9 | SQL 계층: SQLSTATE 오류, PG 텍스트 입출력(float8 최단 표현, timestamp), 식 평가(3값 논리, overflow, 캐스트), 바인더(PG 타입 규칙, unknown/numeric 리터럴, 집계·GROUP BY·HAVING·ORDER BY·DISTINCT·LIMIT, INNER/LEFT/CROSS JOIN), Volcano 실행기(seq/index scan, nested loop/hash join, hash 집계, 정렬), 세션과 트랜잭션 블록(25P02), DDL, INSERT/UPDATE/DELETE(RC EvalPlanQual, SI 직렬화 오류), 규칙 기반 플래너(push-down, 인덱스 범위, hash join), sqllogictest(PG 18로 기대값 생성), SQL 크래시 테스트 | `12479e5`..(이 커밋) |
| 1-8 | 카탈로그: 부트스트랩 xid, OID 할당(NEXTOID WAL), pending file deletes(COMMIT/ABORT 레코드의 relation 목록), B+Tree unique 검사(10단계에서 앞당김), sys_class/sys_attribute/sys_index와 인덱스, catalog::initdb, MVCC 조회, 트랜잭션 CREATE/DROP TABLE, CREATE/DROP INDEX(기존 행 색인), DML용 인덱스 유지 헬퍼, 카탈로그 vacuum | `73bdc31`..(이 커밋) |
| 1-7 | 수동 VACUUM: xmin horizon 등록, HeapTupleSatisfiesVacuum, heap prune/vacuum(DEAD→UNUSED), 메모리 FSM과 insert 재사용, B+Tree bulk delete(물리 순서 스캔), 빈 leaf 2단계 삭제(HALF_DEAD→DELETED), vacuum 진입점, 통합 테스트 | `522717c`..(이 커밋) |
| 1-6 | 트랜잭션 + MVCC + lock manager: TxnId/ProcArray/스냅샷/trait, CLOG(버퍼 풀 relation)와 커밋·abort WAL, 가시성 판단(스냅샷 우선), PG 8모드 lock manager, deadlock 검출, lock_timeout, Transaction(RC/SI), heap MVCC DML(TM_Result, xid 대기, SI 직렬화 오류, 갱신 체인), 가시 스캔과 hint 일괄 설정, 격리 수준 시나리오 테스트 | `0ecc010`..(이 커밋) |
| 1-5 | WAL + 복구: 레코드 형식, 세그먼트/control 파일, FPW, hint FPI, WAL-before-data, heap/btree physiological 로깅과 redo, INCOMPLETE_SPLIT 마무리, 복구, 체크포인트, pending sync, 체크포인트 스레드, bgwriter, 세그먼트 삭제, kill -9 테스트 | `1f9ca23`..`a9432b5` |

DESIGN.md 변경 이력: r3(블록 크기 sysfs, CRC32C, sync 토큰) / r4(hint bit 설정 방식, cmin/cmax, 패딩 없음, NUMERIC·타입 OID) / r5(B+Tree 키·TID·NULL·split) / r6(WAL 방식, abort 정책, control 파일, 세그먼트, kill -9 테스트) / r7(CLOG, lock 모드, 행 대기, xid 발급 시점, 동기 커밋, SAVEPOINT 제외) / r8(vacuum horizon, ShareUpdateExclusive, 메모리 FSM, B+Tree 페이지 삭제 범위) / r9(트랜잭션 DDL) / r10(카탈로그 이름·캐시 없음·relname unique·부트스트랩 xid·pending deletes·OID·CREATE INDEX lock) / r11(SQL 범위, 규칙 기반 플래너, 메모리 내 처리, 타입 규칙과 NUMERIC 전 처리, 출력 형식, 세션 규칙, sqllogictest용 PG) / r12(sys_constraint, CHECK·DEFAULT 텍스트 저장, PK 구성, 10단계 범위) / r13(키 잠금, FK 검사 방식, CASCADE/SET NULL/SET DEFAULT를 open_questions에서 이동) / r14(테이블 통계, VACUUM 명령, autovacuum, pg_stat_user_tables, 플래너 통계 제외) / r15(서버 실행·설정, 프로토콜 범위, 접속 제어, 세션 설정, 통계 뷰, 종료, 로그) / r16(채널 인증 결정, 세그먼트 전환, 아카이브, 베이스 백업, 복원과 PITR, 커밋 시각) / r17(아카이브 세그먼트 내용 비교) / r18(이름 Tidemark).

## 모듈 지도

```
src/storage   페이지, slotted page, 체크섬, 파일 접근 trait, O_DIRECT 백엔드, DiskManager
src/buffer    버퍼 풀, PinGuard, FlushControl
src/types     데이터 타입과 직렬화 (varlena)
src/access    tuple(튜플 형식), heap(MVCC DML 포함), btree(key/page/tree), visibility, redo 분기
src/txn       Xid/TxnId, ProcArray, Snapshot, CLOG, LocalTxnManager, Transaction(RC/SI)
src/lock      lock manager (PG 8모드, FIFO, xid 대기, deadlock 검출, lock_timeout)
src/stats     테이블 통계 (메모리 카운터, 트랜잭션별 집계 반영, vacuum 결과)
src/vacuum    수동 VACUUM 진입점 (prune → 인덱스 bulk delete → UNUSED → 빈 leaf 삭제)
src/catalog   시스템 카탈로그 (schema, initdb, 조회, CREATE/DROP TABLE/INDEX, 인덱스 유지)
src/server    config(tidemark.conf), conn(프로토콜 루프), log, 리스너와 종료 (mod.rs); src/main.rs는 tidemark 바이너리
src/sql       error(SQLSTATE), datum(텍스트 입출력), expr(식 평가), binder, plan, planner, exec(Volcano), session(트랜잭션 블록, DML),
              writer(행 쓰기: 제약, 인덱스, FK와 연쇄 동작), ri(FK 검사와 키 잠금), autovacuum(백그라운드 스레드), sysviews(pg_stat_*, pg_locks), settings(SET/SHOW), activity(세션 목록), params(프로토콜 파라미터)
src/wal       record, log(WAL 쓰기/읽기), control, recovery(Engine, initdb, checkpoint, 아카이브 복구), archive(아카이브 디렉터리), background
src/backup    archiver(아카이브 스레드), base(베이스 백업), restore(복원 준비와 목표 해석)
tests/        O_DIRECT 통합 테스트, WAL, 버퍼 풀 스트레스, kill -9, 격리 수준 시나리오, vacuum, 카탈로그, SQL 크래시, 베이스 백업, PITR(바이너리),
              sqllogictest(tests/slt/*.slt, 기대값은 PostgreSQL 18 C locale이 생성; docs/SETUP.md)
docs/         SETUP.md(환경), PROGRESS.md(이 문서), notes.md(구현 중 미결 사항)
```

테스트: 368개 통과 (pg_stat_replication은 기존 테스트에 검사 추가) (단위·통합·sqllogictest 8개 파일), ignored 2개 (PG 기대값 생성, 실제 psql로 서버 확인).

## 진행 중: 2단계 15번 (WAL 전송 + 대기 사본 재생, async) — 약 92%

결정은 DESIGN.md r19, r20 (ha_and_backup_design [WAL 스트리밍 복제]).

완료한 단위:
- `0ca92cd` wal: 보유자별 세그먼트 hold, flush 대기, 저장된 WAL 바이트 읽기/이어 붙이기, WalReader::refresh
- `d588bbd` replication: 복제 프레임(protocol.rs)과 HMAC 상호 인증(auth.rs)
- `d35e1ef` replication: WAL sender(sender.rs) — 주소 검사, max_wal_senders, Start 검사, 전송/keepalive, 피드백 스레드, 연결 중 hold, timeout, 종료 시 남은 WAL 전송
- `bc630b4` server: 운영 노드 설정(max_wal_senders, replication_port, replication_secret_file, allowed_standbys, wal_sender_timeout), 비밀 파일 권한 검사, `tidemark server`에서 sender 시작(종료 체크포인트 뒤 정지)
- `c046ca3` tests/replication.rs: 바이너리에서 최소 대기 사본으로 WAL 전송
- `7fc8a07` replication: WAL 수신기(receiver.rs) — 접속·인증·Start(로컬 WAL 끝), append+flush+피드백, 재접속
- `31b68e2` wal: 대기 사본 모드(standby.rs) — control 파일 복구 요청 종류 Standby, 일반 기동 거부, 로컬 WAL 재생 후 flush된 끝을 따라가는 재생 스레드, 재생 단계 공유(recovery::replay_record)
- `d01e5be` wal: restartpoint — 체크포인트 레코드 재생 후 restartpoint_interval마다와 정지 시, 페이지 쓰기 → control checkpoint/redo 이동 → 오래된 세그먼트 삭제
- `4780c20` server: `tidemark restore --standby`(복구 요청 Standby만 기록), `tidemark server`의 대기 사본 기동(Standby + WalReceiver + 재생 위치 피드백, 재생 실패 시 종료), 클라이언트는 FATAL 57P03 "Hot standby mode is disabled."로 거절(r20), 설정 primary_address·wal_receiver_timeout·wal_retrieve_retry_interval·cluster_name
- `497ee99` wal: restartpoint가 control 파일의 next_xid도 재생한 레코드의 최대 xid 다음으로 올린다 (이전에는 next_oid만 올려, restartpoint 뒤 재생할 것 없이 기동한 사본이 백업 시점 next_xid로 시작해 이후 커밋된 행이 보이지 않았음; 통합 테스트가 찾음)
- (이 커밋) tests/standby.rs: 운영 노드 + 대기 사본 두 프로세스 — restore --standby, 57P03 거절, 대기 사본 재시작, 운영 노드 재시작 후 재접속, 운영 노드 종료 체크포인트까지 restartpoint, 복구 요청을 지운 사본으로 내용(UPDATE/DELETE/새 테이블/unique 인덱스) 확인

- (이 커밋) sql: pg_stat_replication(운영 노드; sender 상태를 조회 시 계산, LSN은 text). 뒤처진 대기 사본은 재시작해 기동 재생이 아카이브에서 따라잡고, 대기 사본 쪽 아카이브는 이후로 미룸 — 둘 다 docs/notes.md에 DESIGN r21 제안으로 기록(검토 후 DESIGN.md 반영).

남은 단위:
1. DESIGN r21 반영(docs/notes.md의 제안, 사용자 확인 필요).
2. 단계 마무리: docs/SETUP.md(대기 사본 구성), 이 문서 갱신.

1단계 마무리 후보(필요할 때): pg_catalog 뷰(psql `\d`, JDBC 메타데이터), 묵시적 트랜잭션(여러 문장, extended의 Sync 단위), 문장 취소, NUMERIC.

## 이전 단계에서 넘어온 한계와 미결 사항

- (6단계에서 해소) 미커밋 행 비가시, 커밋 flush 후 hint, 동시 delete/update 보호.
- B+Tree 엔트리에는 가시성 정보가 없다: 인덱스 스캔은 heap에서 다시 확인해야 한다 (`fetch_visible`). unique 검사는 10단계.
- (9단계에서 해소) Read Committed의 EvalPlanQual.
- (7단계에서 해소) xmin horizon 추적.
- vacuum은 죽은 TID를 전부 메모리에 담는다 (PG는 maintenance_work_mem 단위 배치).
- FSM은 메모리 기반이라 재시작 후 다음 vacuum까지 비어 있다 (r8). update의 새 버전은 FSM을 쓰지 않는다.
- 삭제된 B+Tree 페이지는 재사용하지 않는다. 부모의 마지막 자식인 빈 leaf와 빈 내부 페이지는 삭제하지 않는다 (r8).
- 빈 leaf 삭제는 부모를 찾으려고 부모 레벨을 왼쪽부터 훑는다 (큰 인덱스에서 느림).
- CLOG 잘라내기 없음.
- 카탈로그 캐시 없음: 조회마다 카탈로그 인덱스와 heap을 읽는다 (r10). 인덱스의 sys_index 행 찾기는 sys_index 스캔.
- 크래시 당시 진행 중이던 CREATE의 파일은 고아로 남는다 (PG와 같은 한계).
- unique 오류 후 트랜잭션은 반드시 abort해야 한다 (넣은 heap 행이 남음). savepoint 없음.
- (9단계에서 해소) SQL DDL.
- SQL 미지원: 서브쿼리, CTE, 윈도 함수, UNION, RIGHT/FULL JOIN, USING/NATURAL, RETURNING, EXPLAIN.
- 제약: ALTER TABLE ADD/DROP CONSTRAINT 없음 (r12). CHECK/DEFAULT는 문장마다 텍스트를 다시 파싱·바인딩한다 (캐시 없음). 이름 길이 63바이트 절단 없음. UNIQUE NULLS NOT DISTINCT 미지원.
- 열 목록 없는 `INSERT INTO t SELECT * FROM 더 좁은 테이블`은 PG와 달리 오류 (VALUES와 명시적 select 목록은 PG처럼 앞 컬럼만 채움).
- FK: NO ACTION도 행 단위 즉시 검사 (PG는 문장 끝 검사라 `UPDATE p SET id = id + 1`처럼 키를 밀어내는 문장이 PG에서는 되고 여기서는 실패할 수 있음, r13). 자식 쪽 검사도 행 단위라 한 INSERT 안에서 뒤 행을 참조하는 앞 행은 실패. MATCH FULL, DEFERRABLE, ALTER TABLE로 FK 추가 없음. 자식 인덱스가 없으면 부모 삭제마다 자식 전체 스캔.
- (13단계에서 해소) 키 잠금 상한, lock_timeout, autovacuum 설정은 tidemark.conf로 노출.
- 통계(r14): 메모리에만 있어 재시작(정상 종료 포함)하면 초기화된다 (PG는 정상 종료 시 보존). vacuum이 덮어쓰는 동안 반영된 변경 일부가 사라질 수 있다(PG와 같은 경쟁). seq_scan/idx_scan 등 읽기 통계, n_mod_since_analyze, pg_stat_all_tables/sys 뷰 없음. 시각은 timestamp(UTC).
- VACUUM은 테이블 하나 또는 전체만 (sqlparser가 `VACUUM a, b`와 `VACUUM (옵션)`을 파싱하지 못함). FULL 등 옵션 0A000. pg_stat_user_tables는 쓰기 시도 시 42P01(PG는 뷰 변경 오류).
- autovacuum: 스레드 하나가 테이블을 순서대로 처리, 실행 중 충돌 lock 요청이 와도 스스로 취소하지 않음 (DDL이 기다림). 삽입 기반 autovacuum과 테이블별 설정 없음. 설정은 구조체로만 받음 (13단계에서 노출). 오류는 stderr.
- 플래너 통계 없음: 규칙 기반 플래너 유지 (r14). 부모의 다른 컬럼만 바꾸는 UPDATE는 키 잠금을 잡지 않는다 (PG의 FOR NO KEY UPDATE와 같은 효과).
- 커밋 `e05041c`(DESIGN r13 문서 커밋)에 키 잠금 코드가 함께 들어갔다 (다음 커밋 `a48db1b`가 그 설명).
- NUMERIC 없음: 소수 리터럴은 float8로 흡수되는 곳에서만 허용, avg(정수)·sum(int8)은 0A000 (r11). 정수와 소수 리터럴 비교는 float8로 한다 (int8의 2^53 넘는 값에서 PG와 다를 수 있음).
- 여러 문장을 한 번에 보내면 문장마다 따로 자동 커밋한다 (PG는 묵시적 트랜잭션 하나).
- SI 트랜잭션의 첫 스냅샷은 테이블 lock 대기 전에 잡힌다 (PG는 lock 후).
- 인덱스 스캔은 시작할 때 범위의 TID를 모두 모은다. hash join/집계/정렬/nested loop의 내부 입력은 전부 메모리 (r11).
- 결과는 문장 단위로 모두 모은 뒤 반환한다 (extended의 max_rows도 다 실행한 결과를 나눠 보냄).
- NOTICE/WARNING은 문자열 목록을 서버가 NoticeResponse로 바꾼다 (SQLSTATE는 01000/00000 고정).
- 플래너는 Project/Aggregate 위의 조건을 내려보내지 않는다. 인덱스 선택은 `컬럼 op 상수` 형태만 (IN, IS NULL, 타입 변환된 컬럼 제외).
- UPDATE는 HOT 없이 모든 인덱스에 새 엔트리를 넣는다.
- lock manager는 전역 mutex 하나 (PG는 16 파티션). 행 갱신 대기는 공정성 보장 없음 (r7).
- CLOG 잘라내기 없음.
- 크래시 한 번마다 인덱스 엔트리 없는 미커밋 heap 행이 남을 수 있음 (보이지 않음, vacuum 대상).
- TOAST 없음 (튜플은 한 페이지 이내).
- smgr DROP 레코드 없음. timeline history 파일 없음: 복구는 백업의 timeline만 따라간다 (16단계).
- 백업·PITR(r16): 베이스 백업은 서버 쪽 디렉터리에만 쓴다(네트워크 백업은 15단계 이후), 한 번에 하나. pg_current_wal_lsn()·pg_switch_wal()은 pg_lsn이 없어 text. `SELECT tidemark_base_backup('x')`는 PG의 레코드 한 컬럼 대신 세 컬럼. 아카이브 복구 중 세그먼트는 아카이브를 우선한다. 아카이브 정리(오래된 세그먼트 삭제)는 운영자가 한다. `--archive` 없이 복원한 두 클러스터는 같은 timeline이 될 수 있다 (같은 아카이브에 쓰면 r17로 검출만 함).
- WAL: insert lock 하나, flush 시 버퍼 복사, 메모리 버퍼 상한 없음.
- 버퍼 풀 크기 검사는 세션당 16 pin 추정에 기댄다 (측정한 상한 아님; B+Tree insert는 레벨당 약 2개 pin).
- ha 모드에서 모든 victim의 flush가 보류될 때의 동작: 미결 (`docs/notes.md`, 20단계 전 결정).
- 관측성: 자체 stderr 로그(r15). tracing 도입 여부는 open_questions에 남아 있다.
- 서버(r15): trust만, SSL 없음(거절), 프로토콜 3.0만. CancelRequest는 효과 없음(실행 중 문장 중단 불가, statement_timeout은 0만). COPY 없음. pg_catalog 없음(psql `\d`, JDBC 메타데이터 조회 불가). extended query도 Execute마다 자동 커밋(PG는 Sync까지 묵시적 트랜잭션). Bind마다 다시 바인딩·계획(계획 캐시 없음). 파라미터 타입은 추론하지 않음(ParameterDescription은 지정 없으면 text). 완료된 포털 재실행은 EmptyQueryResponse. 남은 행이 정확히 max_rows면 PG와 달리 바로 CommandComplete.
- `listen_addresses='*'`는 0.0.0.0만 받는다 (IPV6_V6ONLY를 설정할 수 없어 [::] bind가 실패, 로그만 남김). startup의 알 수 없는 파라미터는 FATAL 42704. database/user 이름은 검사하지 않음.
- SET은 롤백되지 않음, SET LOCAL과 SHOW ALL 없음. pg_locks의 FK 키 잠금은 locktype 'key'(PG에 없음). pg_stat_activity에 backend_type 등 없음. 내장 세션(db.session())도 목록에 보인다.
- 종료 시 실행 중인 문장은 끝날 때까지 최대 5초 기다리고, 그 뒤에는 남겨 둔 채 체크포인트 후 종료 (미완료 트랜잭션은 다음 기동 시 복구가 abort).
- 커밋 `f6fbe37`은 컴파일되지 않는 tests/psql.rs를 담았다 (검사 실패를 확인하지 않고 커밋; 다음 커밋 `ce2a1ab`이 수정).
