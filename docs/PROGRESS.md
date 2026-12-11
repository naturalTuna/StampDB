# 진행 상황

마지막 갱신: 2026-12-11 (28번 완료)

## 진행률

| 기준 | 진행률 |
|---|---|
| 전체 로드맵 22개 항목 중 완료 | 22개 (100%) |
| 로드맵 이후 항목(23~29번) 7개 중 완료 | 6개 (23번 NUMERIC, 24번 묵시적 트랜잭션, 25번 SCRAM 인증, 26번 카탈로그 조회, 27번 문장 취소, 28번 패키징) |
| 3단계(공유 스토리지 다중 reader, 19~22번) 4개 중 완료 | 4개 (100%) |
| 1단계(단일 노드, psql 접속까지) 13개 중 완료 | 13개 (100%) |
| 2단계(복제와 백업, 14~18번) 5개 중 완료 | 5개 (100%) |
| 작업량 가중 추정 (전체) | 100% (로드맵 기준; 아래 한계는 남아 있다) |

로드맵의 22개 항목을 모두 구현했다. 18~22번에서 추천대로 정한 세부는 DESIGN.md r26~r30으로 옮겼다. 남은 것은 아래 한계들이다.

## 다음에 이어서 할 일 (재개 지점)

작업 트리는 깨끗하고 모든 작업이 커밋되어 origin/main에 올라가 있다(2026-12-11, 28번까지; VM을 내리기 전 정리). 새 VM이나 새 세션에서는 이 절부터 읽는다 (환경 준비는 `docs/SETUP.md`의 "새 VM 준비": git, gcc, rustup stable, rustfmt·clippy, `rustup target add x86_64-unknown-linux-musl`, sqllogictest와 psql 테스트용 PG 18은 `~/pg18`).

**새 VM에서 재개 순서**
1. SETUP.md "새 VM 준비"대로 환경을 만들고 `git clone` 후 `make check`(네 가지 완료 조건)가 통과하는지 본다.
2. 실제 psql 테스트: PG 18을 SETUP.md대로 `~/pg18`에 빌드한 뒤 `TIDEMARK_PSQL=$HOME/pg18/bin/psql cargo test --test psql -- --ignored`.
3. 다음 작업은 **29번 비교 벤치마크**(아래 0). 시작할 때 측정 설계(부하 종류, 도구, PG 18 설정 맞추기, 처리량·복구 시간·전환 RTO의 측정 방법)를 먼저 제시한다. 빌드는 `make native`(glibc; musl 정적 빌드는 malloc이 느릴 수 있음)로 하고, 같은 VM에서 musl 정적 빌드와의 차이도 한 번 잰다.
4. DESIGN 반영 대기(사용자 지시가 있으면 r34로): docs/notes.md의 26번(카탈로그 뷰), 27번(문장 취소; r15의 CancelRequest·statement_timeout 문구와 r24의 "문장 취소가 없으므로" 문구 수정 포함), 28번(패키징).

0. **방향 (2026-12-09, 사용자)**: PG를 Rust로 다시 만드는 것이 아니라 자체 DB를 서비스 수준으로 만들고 상용·오픈소스 DB와 장단점을 비교하는 것이 목표다. 그에 맞춰 로드맵 이후 순서를 24~29번으로 정했다(DESIGN r32 tasks): 24 묵시적 트랜잭션(완료) → 25 SCRAM-SHA-256 인증 + 사용자 카탈로그 + 접속 규칙(완료) → 26 카탈로그 조회 뷰 + SHOW TABLES/DESCRIBE(완료) → 27 문장 취소 + statement_timeout(완료) → 28 패키징(완료) → **29 비교 벤치마크(다음)**. pg_catalog 호환은 GUI 도구 호환이 필요해질 때 다시 본다.
1. **로드맵 22개 항목 완료.** 마지막 항목인 3단계 22번(writer 장애 시 reader 승격)은 아래 "완료: 3단계 22번"에 있다. 다음 작업은 정해져 있지 않다: 사용자가 정한다(후보: 아래 한계 중 고를 것, open_questions, docs/notes.md의 미결).
2. 사용자가 할 일: `CLAUDE.md`의 "현재 단계" 줄 갱신 (아직 16번으로 적혀 있다; 로드맵 22번과 로드맵 이후 28번까지 끝났다).
3. (해소) DESIGN 반영: 18번 세부는 r26, 19번은 r27, 20번은 r28, 21번은 r29, 22번은 r30 (2026-12-09). `docs/notes.md`에는 pg_stat_replication에서 reader를 구분하는 방법 하나가 미결로 남았다.
4. (해소) 20번 전에 결정할 것이던 "모든 victim의 flush가 보류될 때"는 20번 설계에서 정했다 (기다린 뒤 제외).
5. (해소 추정) 2026-12-07의 이름 모를 단위 테스트 실패: 2026-12-09 전체 실행에서 `replication::sender::tests::streams_the_stored_wal_and_follows_it`가 `flushed > sent` 상태를 보고 실패했다. sender가 WAL을 소켓에 쓴 뒤에 `sent`를 갱신해서, 대기 사본의 피드백이 그 사이에 반영될 수 있었다(pg_stat_replication에도 보일 수 있는 경쟁). 쓰기 전에 갱신하도록 고쳤다(reader 모드도). 같은 테스트가 다시 실패하면 다른 원인이다.
   2026-12-09 25번 3단위 확인 중 전체 `cargo test` 5회 중 1회에서 테스트 하나가 실패했다(이름은 기록하지 못함; 나머지 4회 통과). 다시 보이면 이름을 기록한다.
6. 원격 저장: origin은 GitHub(SSH). 커밋과 push는 사용자가 요청할 때 세션에서 하거나, 사용자가 `git push origin main`으로 올린다. `git status -sb`의 "앞에: N"이 0이 아니면 아직 올라가지 않은 것이다.

## 완료: 28번 (패키징)

설계는 docs/notes.md "Packaging" (DESIGN 반영 대기: r34 후보).

완료한 단위:
- (이 문서와 같은 커밋) Makefile: `make`(musl 정적 바이너리, psm의 어셈블리는 호스트 gcc), `make native`(glibc 동적, 벤치마크용), `make install`/`install-native`/`uninstall`(PREFIX, DESTDIR, strip, cargo 호출 없음), `make check`, `make dist`(tar.gz). `packaging/tidemark.service`(systemd 유닛 예시). 확인: 정적 바이너리로 initdb·서버·실제 psql 질의와 statement_timeout, DESTDIR 설치·제거, dist 내용, native 빌드. docs/SETUP.md에 musl 타깃 준비와 빌드·설치 절.

남은 단위: 없음. 남은 한계: x86_64만(aarch64 타깃 없음), 배포판 패키지(rpm/deb) 없음, sd_notify(Type=notify) 없음, 설정 reload(SIGHUP) 없음, musl malloc이 native보다 느릴 수 있음(측정은 29번).

## 완료: 27번 (문장 취소 + statement_timeout)

설계는 docs/notes.md "Statement cancel and statement_timeout" (DESIGN 반영 대기: 사용자 지시가 있으면 r34로 옮긴다).

완료한 단위:
- interrupt: 세션별 `Interrupt`(취소 플래그, 문장 deadline, span 카운터로 늦은 취소가 다음 문장에 닿지 않음), 안전 지점의 검사(seq scan 페이지마다, index scan TID마다·범위 수집 1024개마다, nested loop 안쪽 1024행마다, 모든 잠금 대기), `LockManager::wake_all`, 57014(user request / statement timeout), statement_timeout을 SET과 tidemark.conf로 설정(문장마다), `Database::cancel_backend(pid)`, `SELECT pg_sleep(n)`. 테스트: interrupt 단위 3개, sql `statement_timeout_and_pg_sleep`, `statement_timeout_ends_lock_waits`, `cancel_backend_stops_the_running_statement`.

- server: CancelRequest 처리(세션별 /dev/urandom 키, 상수 시간 비교, 틀린 키·pid는 로그만, access.conf 대상 아님, pgwire가 키를 바이트로 디코드하므로 4바이트 big-endian으로 읽음), `SELECT pg_cancel_backend(pid)`(정수 리터럴; superuser는 모두, 그 밖은 같은 사용자 세션만, 42501; 없는 pid는 false + WARNING). 테스트: sql `pg_cancel_backend_function`, 서버 `cancel_request`(유휴 취소 무시, 틀린 키·pid 무시, 실행 중 취소, statement_timeout), 실제 psql에서 SIGINT(Ctrl-C) 취소 확인(통과).

- wal/sql: 동기 복제 커밋 대기(sync/sync_strict)의 취소·statement_timeout — 커밋은 로컬에 남고 클라이언트에 WARNING(PG 문구), 취소는 소비되어 메시지의 뒤 문장은 계속, 묵시적 커밋은 자기 timeout 구간을 받고 extended Sync에서도 취소 가능(`SyncRep::wait_interruptible`, `TransactionManager::commit_interruptible`, `Interrupt::consume`). CREATE INDEX 색인 생성은 heap 페이지마다, VACUUM은 prune 페이지마다와 인덱스 단계 전에 검사(SQL VACUUM의 트랜잭션에도 세션 interrupt 연결). 테스트: syncrep `cancel_and_timeout_end_a_strict_wait`, sql `cancel_and_timeout_end_a_commit_waiting_for_a_standby`, `create_index_and_vacuum_can_be_canceled`.

- (이 문서와 같은 커밋) 문서: docs/SETUP.md 서버 절에 취소·statement_timeout·pg_sleep, 복제 모드 절에 sync_strict 대기 취소.

남은 단위: 없음. 남은 한계: pg_cancel_backend는 정수 리터럴 인자만(행마다 부르는 형태 없음), pg_terminate_backend 없음, Parse/Bind/Describe는 timeout 대상 아님, 정렬·해시 집계의 메모리 내 처리 자체(입력 스캔 뒤)는 중간에 멈추지 않음, autovacuum이 충돌 잠금 요청에 스스로 물러나지 않음, idle_in_transaction_session_timeout 없음. DESIGN 반영 대기(r34 후보): r15의 CancelRequest·statement_timeout 문구, r24의 "문장 취소가 없으므로" 문구.

## 완료: 26번 (카탈로그 조회 뷰 + SHOW TABLES/DESCRIBE)

설계는 docs/notes.md "Catalog views and SHOW TABLES/DESCRIBE" (DESIGN 반영 대기: 사용자 지시가 있으면 r34로 옮긴다).

완료한 단위:
- sql: 조회 시 계산하는 카탈로그 뷰 tm_tables, tm_columns, tm_indexes, tm_constraints(정의를 SQL로), tm_users(verifier 없음, 누구나 읽음). 시스템 뷰 이름(pg_stat_*, pg_locks, tm_*)으로 CREATE TABLE/INDEX는 42P07. 테스트 `sql::tests::catalog_views`.

- (이 문서와 같은 커밋) sql: SHOW TABLES, DESCRIBE/DESC t, SHOW COLUMNS FROM|IN t를 바인더에서 상수 질의로 응답(extended Describe, reader 노드 동작, AccessShare 잠금, 없는 테이블 42P01, 인덱스 42809, 시스템 뷰도 설명). LIKE/LIMIT/FULL/FROM 스키마, EXPLAIN t는 0A000. 테스트 `sql::tests::show_tables_and_describe`, reader 테스트에 조회 추가, 실제 psql 테스트에 SHOW TABLES/DESCRIBE/tm_constraints(extended) 추가(통과). docs/SETUP.md에 안내.

남은 단위: 없음. 남은 한계: 스키마 붙은 이름(information_schema, pg_catalog) 없음이라 psql `\d`와 GUI 도구의 스키마 탐색은 동작하지 않음, SHOW의 LIKE 필터 없음, 크기는 파일 블록 수(빈 공간 구분 없음).

## 완료: 25번 (SCRAM-SHA-256 인증 + 사용자 카탈로그 + 접속 규칙)

설계는 DESIGN r33 ([인증과 접속], [서버 실행]).

완료한 단위:
- auth: 새 모듈 `auth` — `base64`(RFC 4648, 정규형만 받음), `scram`(PBKDF2-HMAC-SHA256, PG 형식 verifier `SCRAM-SHA-256$iter:salt$StoredKey:ServerKey`의 생성·파싱, 서버 쪽 교환 `ServerExchange`(gs2 `n`/`y`만, `p`는 거절, authzid 거절, mock 교환), 테스트·도구용 `Client`), `random_bytes`(/dev/urandom). 테스트: RFC 7677 벡터(서버·클라이언트), PG 18이 만든 verifier와 같은 값, 틀린 비밀번호·mock·변조된 메시지.

- catalog: 시스템 테이블 `sys_user`(rel 1260: oid, usename, usesuper, usecanlogin, passwd; usename unique 인덱스 2676), initdb가 부트스트랩 superuser(oid 10)를 만듦(`catalog::initdb_with` + `BootstrapUser`; `catalog::initdb`는 비밀번호 없는 `tidemark`), `lookup_user`/`users`/`create_user`/`alter_user`(행 삭제 후 다시 삽입)/`drop_user`(부트스트랩 사용자는 55006 거절), 새 오류 DuplicateUser(42710)·UndefinedUser(42704)·ConcurrentUpdate("tuple concurrently updated", 카탈로그 행 동시 변경 전체에 적용). `tidemark initdb -U <user> --pwfile <file>`(기본 사용자는 $USER, 비밀번호 파일의 첫 줄을 SCRAM verifier로 저장). 테스트: 부트스트랩 사용자, 트랜잭션 안의 생성·변경·삭제와 재시작, 동시 생성 대기, 동시 변경 실패.

- sql: CREATE ROLE/USER(USER는 LOGIN 포함; sqlparser가 PG 방언에서도 CREATE USER를 Snowflake 문법으로 읽어서 `session::parse`가 `CREATE USER`를 `parse_create_role` + LOGIN으로 읽는다), ALTER ROLE/USER(SUPERUSER, LOGIN, PASSWORD, PASSWORD NULL), DROP ROLE/USER [IF EXISTS] 여러 이름. 옵션: 모든 역할이 이미 그런 값(INHERIT, NOCREATEDB, NOCREATEROLE, NOREPLICATION, NOBYPASSRLS; pg_dumpall이 쓰는 형태)은 받고, 나머지(CREATEDB, REPLICATION, VALID UNTIL, CONNECTION LIMIT, IN ROLE, RENAME, SET 등)는 0A000. PASSWORD는 SCRAM verifier 형식이면 그대로, 아니면 새 verifier로 저장, 빈 문자열은 비밀번호 제거 + PG NOTICE. 권한(42501, PG 문구): 역할 관리는 superuser만, 일반 사용자는 자기 비밀번호만 변경, 부트스트랩 사용자의 NOSUPERUSER 거절, pg_switch_wal()·tidemark_base_backup()은 superuser만("permission denied for function ..."), sys_user 읽기는 superuser만("permission denied for table sys_user"; 바인더가 sys_user를 만날 때만 조회해서 다른 질의에는 비용 없음). 현재 사용자 DROP은 55006. superuser 여부는 캐시 없이 문장의 트랜잭션에서 sys_user를 조회(같은 트랜잭션의 변경이 바로 반영). reader에서는 세 명령 모두 25006. 바이너리로 initdb하는 통합 테스트(pitr, standby, fencing, replication)는 접속 사용자와 같게 `-U tester`. 테스트: sql 단위 4개(생성·변경·삭제와 오류 코드, 트랜잭션 롤백, 권한, CREATE USER 파싱), reader 거절 목록에 3개 추가.

- server: 접속 규칙 파일 `<dir>/access.conf`(새 모듈 `server::access`: `<user|all> <IP|CIDR|loopback|all> <trust|scram-sha-256|reject>`, 첫 일치, 일치 없음·reject는 28000 "no access.conf entry for ..."/"access.conf rejects connection for ..."), `allowed_clients` 설정 제거(기존 파일에 있으면 알 수 없는 설정으로 기동 오류). 파일은 접속마다 mtime+크기를 보고 바뀌었으면 다시 읽고, 틀린 새 버전은 로그 후 이전 규칙 유지(파일 없음도 같음). 기동 시 파일이 없거나 틀리면 기동 오류. writer·reader 모두 데이터 디렉터리의 파일(reader는 writer와 같은 디렉터리라 같은 규칙). startup: trust는 사용자 존재(28000 role does not exist)·LOGIN(28000 not permitted to log in) 검사, scram은 SASL 교환(SCRAM-SHA-256만 제시), 없는 사용자·비밀번호 없는 사용자는 mock 교환(프로세스별 비밀)으로 틀린 비밀번호와 같은 28P01, 이유는 서버 로그에만. 인증 뒤 max_connections 검사(PG처럼). is_superuser를 실제 값으로 보고. 클라이언트가 비밀번호 요청에서 끊으면(psql) 조용히 끝. `initdb --auth trust|scram-sha-256`(기본 trust, scram은 --pwfile 필요)이 기본 access.conf(`all loopback <auth>`, `all all scram-sha-256`)를 씀. 베이스 백업이 access.conf도 복사(복원한 디렉터리가 기동 가능하도록). 대기 사본(standby)은 어차피 모든 클라이언트를 57P03으로 거절하므로 규칙을 읽지 않음. 테스트: access 단위 4개(첫 일치, 기본 파일, 틀린 줄, 다시 읽기·오류 시 유지), 통합 2개(SCRAM 성공·실패·mock·NOLOGIN·중도 종료, 규칙 reject·일치 없음·편집 반영·틀린 편집 유지), 바이너리 테스트는 `-U tester`.

- (이 문서와 같은 커밋) 확인과 문서: 실제 psql 테스트(tests/psql.rs)를 `initdb -U alice --pwfile --auth scram-sha-256`으로 바꿔 libpq의 SCRAM 교환, CREATE USER 후 그 사용자로 로그인, 일반 사용자의 DROP ROLE 거절(42501), 틀린 비밀번호와 없는 사용자가 같은 28P01인지 확인(통과). docs/SETUP.md 서버 절에 사용자, access.conf, 기존 데이터 디렉터리(initdb 다시) 안내.

남은 단위: 없음. 남은 한계: SASLprep 없음(비ASCII 비밀번호), 테이블 권한(GRANT) 없음, TLS 없음(SCRAM이 비밀번호는 보호하지만 내용은 평문), 비밀번호 만료(VALID UNTIL)·접속 수 제한 없음, 카탈로그 업그레이드 경로 없음.

## 완료한 단계

| 단계 | 내용 | 주요 커밋 |
|---|---|---|
| 1-1 | 디스크 매니저 + 페이지 포맷: aligned buffer, 페이지 헤더, slotted page, CRC32C 체크섬, 파일 접근 trait(fencing 토큰), O_DIRECT 로컬 백엔드, DiskManager | `9b86420`..`ca7a42f` |
| 1-2 | 버퍼 풀: 파티션 매핑, PinGuard/PageRef/PageMut, clock-sweep(PG give-up 규칙), 복사 후 체크섬 flush, FlushControl, extend/flush/drop | `e561e5a`..`ad98a09` |
| 1-3 | Heap + 튜플: 데이터 타입과 varlena, 35B 튜플 헤더(64비트 xid, cmin/cmax 분리), null bitmap, heap insert/fetch/delete/update/scan, 기회적 hint bit | `b65d811`..`48e6358` |
| 1-4 | B+Tree: memcomparable 키 + TID 접미사, Lehman-Yao(right-link, high key), split/루트 split, 90:10, 범위 스캔, 삭제, 동시성 테스트 | `6fb5b00`..`9a805ec` |
| 3-22 | writer 장애 시 reader 승격: WAL의 EPOCH 레코드, witness의 reader heartbeat와 reader 우선 승격, 같은 프로세스에서 크래시 복구로 writer 기동(새 timeline 없음), primary_address 목록과 keepalive의 epoch로 새 writer 찾기, 프로세스 통합 테스트(kill -9, kill -STOP/-CONT, 대기 사본 동반) | `22cb52d`..(이 커밋) |
| 2-18 | fencing + 자동 전환: writer lease와 쓰기 직전 검사(FencedBackend, abort), 자체 failpoint, witness 프로세스(lease 승인, 상태 파일, 승격 판단), 운영 노드의 lease 획득·갱신과 control 파일 epoch, 대기 사본 heartbeat와 자동 승격, 정상 종료 시 resign(계획 전환), witness 확인 뒤 sync 강등, 프로세스 통합 테스트(kill -9, kill -STOP/-CONT, TOCTOU 재현) | `94f18f8`..`66f36d5` |
| 2-17 | sync / sync_strict 복제 모드: 커밋의 대기 사본 flush 대기, sync의 강등과 복귀, sync_strict의 차단, pg_stat_replication.sync_state | `7ef33b5` |
| 2-16 | 수동 전환 + timeline: history 파일, history를 따르는 WAL 읽기·쓰기, `tidemark promote`, 새 timeline을 따라가는 대기 사본, `make-standby` | `8b12619`..`421fe15` |
| 2-15 | WAL 전송 + 대기 사본 재생(async): 세그먼트 hold와 WAL 바이트 읽기/이어 붙이기, 복제 프레임과 HMAC 상호 인증, WAL sender(주소 검사, max_wal_senders, keepalive/피드백, 연결 중 hold, timeout, 종료 시 남은 WAL), 운영 노드 복제 설정, WAL 수신기(재접속), 대기 사본 모드(control 복구 요청 Standby, 재생 스레드), restartpoint(next_oid/next_xid 포함), `restore --standby`와 대기 사본 기동(57P03 거절), pg_stat_replication, 두 프로세스 통합 테스트 | `0ca92cd`..(이 커밋) |
| 28 | 패키징: Makefile(musl 정적 바이너리, native, install/uninstall/dist/check), systemd 유닛 예시 | (이 커밋) |
| 27 | 문장 취소: 세션별 Interrupt(취소 플래그, 문장 deadline), 실행기·잠금 대기·CREATE INDEX·VACUUM의 검사 지점, statement_timeout, pg_sleep, CancelRequest(랜덤 키, 상수 시간 비교), pg_cancel_backend, 동기 복제 커밋 대기의 취소(WARNING), 실제 psql Ctrl+C 확인 | `924c282`..`ec8d13c` |
| 26 | 카탈로그 조회: tm_tables/tm_columns/tm_indexes/tm_constraints/tm_users 뷰, 시스템 뷰 이름 예약, SHOW TABLES, DESCRIBE, SHOW COLUMNS | `1b3c469`..(이 커밋) |
| 25 | SCRAM-SHA-256 인증: auth 모듈(base64, PBKDF2, PG 형식 verifier, 서버 교환), sys_user와 부트스트랩 superuser, CREATE/ALTER/DROP ROLE·USER와 superuser 검사, access.conf(첫 일치, 자동 다시 읽기), mock 교환으로 사용자 이름 숨김, 실제 psql 확인 | `3d27943`..(이 커밋) |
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

DESIGN.md 변경 이력: r3(블록 크기 sysfs, CRC32C, sync 토큰) / r4(hint bit 설정 방식, cmin/cmax, 패딩 없음, NUMERIC·타입 OID) / r5(B+Tree 키·TID·NULL·split) / r6(WAL 방식, abort 정책, control 파일, 세그먼트, kill -9 테스트) / r7(CLOG, lock 모드, 행 대기, xid 발급 시점, 동기 커밋, SAVEPOINT 제외) / r8(vacuum horizon, ShareUpdateExclusive, 메모리 FSM, B+Tree 페이지 삭제 범위) / r9(트랜잭션 DDL) / r10(카탈로그 이름·캐시 없음·relname unique·부트스트랩 xid·pending deletes·OID·CREATE INDEX lock) / r11(SQL 범위, 규칙 기반 플래너, 메모리 내 처리, 타입 규칙과 NUMERIC 전 처리, 출력 형식, 세션 규칙, sqllogictest용 PG) / r12(sys_constraint, CHECK·DEFAULT 텍스트 저장, PK 구성, 10단계 범위) / r13(키 잠금, FK 검사 방식, CASCADE/SET NULL/SET DEFAULT를 open_questions에서 이동) / r14(테이블 통계, VACUUM 명령, autovacuum, pg_stat_user_tables, 플래너 통계 제외) / r15(서버 실행·설정, 프로토콜 범위, 접속 제어, 세션 설정, 통계 뷰, 종료, 로그) / r16(채널 인증 결정, 세그먼트 전환, 아카이브, 베이스 백업, 복원과 PITR, 커밋 시각) / r17(아카이브 세그먼트 내용 비교) / r18(이름 Tidemark) / r19(WAL 스트리밍 복제 채널·sender·대기 사본 모드·restartpoint) / r20(대기 사본 기동·클라이언트 거절·설정) / r21(pg_stat_replication, 뒤처진 대기 사본) / r22(수동 전환과 timeline) / r23(승격 세부: 대기 조건, 남은 promote 파일, 목표 timeline 고정, 일관 지점 전 거절) / r24(복제 모드와 sync/sync_strict 세부) / r25(fencing과 자동 전환) / r26(witness 프로토콜과 노드 동작) / r27(reader 노드) / r28(flush 제약과 reader 지연 한도) / r29(reader 스냅샷, xmin 피드백, 복구 충돌) / r30(reader 승격) / r31(NUMERIC 세부) / r32(로드맵 이후 항목, 묵시적 트랜잭션) / r33(SCRAM 인증, sys_user, access.conf).

## 모듈 지도

```
src/storage   페이지, slotted page, 체크섬, 파일 접근 trait, O_DIRECT 백엔드, DiskManager
src/buffer    버퍼 풀, PinGuard, FlushControl
src/types     데이터 타입과 직렬화 (varlena)
src/access    tuple(튜플 형식), heap(MVCC DML 포함), btree(key/page/tree), visibility, redo 분기
src/txn       Xid/TxnId, ProcArray, Snapshot, CLOG, LocalTxnManager, Transaction(RC/SI)
src/reader    reader 노드(공유 스토리지): index(페이지별 WAL 인덱스), replay(LazyReplay: 읽기 전용 풀의 페이지 소스와 레코드 반영), node(Reader: WAL 따라가기 스레드), redo_for_page
src/lock      lock manager (PG 8모드, FIFO, xid 대기, deadlock 검출, lock_timeout)
src/stats     테이블 통계 (메모리 카운터, 트랜잭션별 집계 반영, vacuum 결과)
src/vacuum    수동 VACUUM 진입점 (prune → 인덱스 bulk delete → UNUSED → 빈 leaf 삭제)
src/catalog   시스템 카탈로그 (schema, initdb, 조회, CREATE/DROP TABLE/INDEX, 인덱스 유지)
src/auth      base64, scram(PBKDF2, verifier, ServerExchange, 테스트용 Client), random_bytes
src/server    config(tidemark.conf), access(access.conf 규칙), conn(프로토콜 루프, 인증), log, 리스너와 종료 (mod.rs); src/main.rs는 tidemark 바이너리
src/interrupt 문장 취소와 statement_timeout (세션별 플래그와 deadline, pg_sleep의 대기)
src/sql       error(SQLSTATE), datum(텍스트 입출력), expr(식 평가), binder, plan, planner, exec(Volcano), session(트랜잭션 블록, DML),
              writer(행 쓰기: 제약, 인덱스, FK와 연쇄 동작), ri(FK 검사와 키 잠금), autovacuum(백그라운드 스레드), sysviews(pg_stat_*, pg_locks), settings(SET/SHOW), activity(세션 목록), params(프로토콜 파라미터)
src/wal       record, log(WAL 쓰기/읽기), control, recovery(Engine, initdb, checkpoint, 아카이브 복구), archive(아카이브 디렉터리), background
src/backup    archiver(아카이브 스레드), base(베이스 백업), restore(복원 준비와 목표 해석)
src/replication protocol(복제 프레임), auth(HMAC 상호 인증, 비밀 파일), sender(WAL sender, reader 모드, pg_stat_replication 상태), receiver(WAL 수신기), attach(reader의 writer 연결)
src/cluster   fence(Lease, FencedBackend, LeaseFlush), failpoint, witness(판단 로직, 상태 파일, 리스너), client(WitnessClient), node(lease 받기, 갱신 스레드)
tests/        O_DIRECT 통합 테스트, WAL, 버퍼 풀 스트레스, kill -9, 격리 수준 시나리오, vacuum, 카탈로그, SQL 크래시, 베이스 백업, PITR(바이너리),
              sqllogictest(tests/slt/*.slt, 기대값은 PostgreSQL 18 C locale이 생성; docs/SETUP.md)
docs/         SETUP.md(환경), PROGRESS.md(이 문서), notes.md(구현 중 미결 사항)
```

테스트: 541개 통과 (단위·통합·sqllogictest 9개 파일), ignored 2개 (PG 기대값 생성, 실제 psql로 서버 확인).

## 완료: 2단계 16번 (수동 전환 + timeline)

결정은 DESIGN.md r22, r23 (ha_and_backup_design [전환과 timeline]). 15번 결정은 r19~r21, 대기 사본 구성은 docs/SETUP.md.

완료한 단위:
- `8b12619` wal: timeline history 파일(timeline.rs — PG 형식, FileKey::History, 읽기/쓰기/아카이브에서 가져오기, 세그먼트·LSN의 timeline 찾기), 백업에서의 복구 분기 시 history 작성(새 timeline 번호에 로컬 history 포함), archiver가 세그먼트보다 먼저 history 아카이브(내용 비교), 베이스 백업에 현재 timeline의 history 포함

- `89284e4` wal: history를 따르는 읽기 — reader는 세그먼트마다 후보 timeline을 새 것부터(아카이브 → 로컬) 시도하고 옛 timeline 파일은 분기점 뒤를 버림, sender 읽기와 체크포인트 삭제도 history 기준, fork_segment(분기 세그먼트 만들기, 복구 분기와 대기 사본 공용), 분기 후 쓰지 않는 세그먼트만 삭제, control 파일 목표 timeline(0 = latest), `restore --target-timeline N|latest`, 대기 사본도 기동 시 latest를 따름(데이터 파일이 분기점을 넘었으면 따르지 않음). tests/pitr.rs: 기본 latest가 다른 복원본의 timeline을 따라가는 것과 `--target-timeline 1`, 실패 시 서버를 남기지 않도록 Drop 추가


- `a03e94d` server: `tidemark promote -D <dir>`(대기 사본인지 확인 → `promote` 파일 생성 → control 파일의 복구 요청이 사라질 때까지 최대 60초 대기 → 새 timeline 출력), `Standby::promote`(flush된 로컬 WAL 끝까지 재생 → restartpoint → 복구 요청을 Standby에서 End로, 목표 timeline은 현재 timeline 고정), 대기 사본이 100ms마다 promote 파일 확인 → 수신기 정지 → 승격 → 리스너 닫기 → 같은 프로세스에서 일반 기동 경로(새 timeline, history, sender·archiver는 설정대로). 기동 시 남아 있던 promote 파일은 지운다(PG와 같음). 일관 지점 전의 승격은 거절하고 대기 사본으로 남는다(프로세스는 오류로 종료). tests/standby.rs: 두 프로세스 승격 테스트

- `c1075a5` replication: 새 timeline을 따라가는 대기 사본 — History{timeline, 내용} 메시지(tag 'T'), sender는 Start의 timeline이 자기 history의 조상이고 시작 LSN이 분기점 이하이면 History를 보내고 연결을 닫음(아니면 PG 문구의 Error), 수신기는 History를 받으면 끝나고 `timeline_switch()`로 알림, `Standby::switch_timeline`(history가 로컬 timeline을 포함하고 분기점이 로컬 WAL 끝 이상인지 검사 → 마지막 restartpoint → history 파일 작성; 넘었으면 Diverged 오류로 대기 사본 그대로), 서버는 같은 프로세스에서 대기 사본을 다시 기동(기동 경로가 latest를 따라 control 파일 timeline 갱신, 전환 뒤에도 timeline이 다르면 오류로 종료). WAL 쓰기도 history 기준: 분기 세그먼트 앞의 바이트는 조상 timeline 파일에 이어 쓰고(`Wal::open_on`), fork_segment는 로컬 WAL 끝이 분기 세그먼트 안일 때만 복사 — 이전에는 뒤처진 대기 사본이 받은 WAL을 reader가 찾지 못했다. 테스트: 뒤처진/갈라진 대기 사본(wal::standby), 두 번째 대기 사본이 승격된 대기 사본을 따라가는 세 프로세스 테스트(tests/standby.rs)

- `421fe15` server: `tidemark make-standby -D <dir> [--archive <dir>]`(backup::restore::make_standby — 정상 종료(Shutdown)이고 복구 요청이 없는 클러스터에만 Standby 요청 기록; 실행 중·크래시·이미 대기 사본·복구 진행 중은 거절). 서버 종료가 control 파일을 Shutdown으로 표시하도록 고침(이전에는 종료 체크포인트만 쓰고 InProduction으로 남았다). tests/standby.rs: 계획 전환 왕복(A→B→A→B, timeline 1→4, 새 베이스 백업 없이), kill -9 후 승격(옛 운영 노드의 make-standby 거절, timeline 2의 베이스 백업으로 대기 사본 재구성 후 다시 승격), 승격을 넘는 PITR(두 노드가 한 아카이브에 기록; latest, timeline 2의 목표 LSN, `--target-timeline 1`). docs/SETUP.md에 전환 절차.

남은 단위: 없음. DESIGN r22 문구 정리는 r24로 반영했다.

## 완료: 2단계 17번 (sync / sync_strict 모드)

결정은 DESIGN.md r24 (decisions [복제 모드]). 기본 모드는 sync(목표 RPO/RTO 결정, 추천 A).

- `7ef33b5` replication: `wal::syncrep::SyncRep`(Wal이 소유; 모드, 따라잡은 대기 사본 집합, 확인된 flush 위치, 조건 변수) — 커밋은 로컬 flush 뒤 실행 중 목록에서 빠지기 전에 `wait(커밋 LSN)`(txn::manager). sender는 flush된 WAL을 모두 보낸 시점의 끝을 목표로 잡고 대기 사본의 flush가 거기 닿으면 `join`, 이후 피드백마다 `report`, 끝날 때 `leave`. sync는 따라잡은 대기 사본이 없으면 기다리지 않고(강등), sync_timeout을 넘긴 커밋이 집합을 비운다(다시 따라잡아야 복귀). sync_strict는 강등 없이 대기, 서버 종료(STOP 플래그)가 WARNING과 함께 해제. 설정 `replication_mode`(기본 sync), `sync_timeout`(기본 10s), sync_strict에 max_wal_senders = 0이면 기동 거부. pg_stat_replication.sync_state가 'sync'/'async'. 테스트: SyncRep 단위 6개, sender 2개(따라잡기 전에는 대기 없음, timeout 뒤 재합류), tests/standby.rs 세 프로세스 시나리오(kill -STOP으로 얼린 대기 사본 → 2초 뒤 강등 → kill -CONT 뒤 복귀, 대기 사본 종료 시 즉시 강등, sync_strict에서 커밋 차단과 다른 세션에 보이지 않음, 대기 사본 복귀로 완료, 종료 시 해제 후 로컬에 커밋됨)

남은 단위: 없음.

## 완료: 2단계 18번 (epoch + lease fencing, failpoint 테스트, witness 자동 전환)

결정은 DESIGN.md r25 (ha_and_backup_design [fencing과 자동 전환 세부]). 공유 스토리지 방식은 미결로 두고 진행한다(추천 A). CLAUDE.md의 현재 단계는 사용자가 18번으로 갱신한다.

완료한 단위:
- `94f18f8` cluster: 새 모듈 `cluster` — `fence::Lease`(epoch와 만료 시각, 요청 시각 기준의 단조 시계, FenceSource 구현), `fence::FencedBackend`(StorageBackend를 감싸 write/create/remove/truncate 직전에 epoch와 lease를 검사; 서버용은 abort, 테스트용은 `StorageError::Fenced` 반환), `failpoint`(TIDEMARK_FAILPOINTS=`이름=동작;...`, 동작 abort/sleep:ms/wait:파일, debug 빌드에만). 검사 직후의 failpoint `fence-checked`로 TOCTOU 창을 단위 테스트에서 재현. 아직 서버에는 연결하지 않았다.

- `097a31f` cluster: witness — 복제 프레임에 메시지 5개 추가(Renew{name, epoch, sync 목록} → Lease{epoch, time} 또는 Leader{epoch, leader}; Beat{name, flushed} → Leader 또는 Promote{epoch, time}), `witness::Core`(시각을 인자로 받는 판단 로직: 첫 요청 노드가 leader, leader의 현재 epoch 갱신만 승인, lease + margin 뒤 동기 상태였던 대기 사본 중 flush가 가장 앞선 것을 승격, 재시작 뒤 lease + margin 대기, 승격 지시 뒤 대기 사본으로 돌아온 leader에게 다시 지시), 상태 파일 `witness.state`(임시 파일 → fsync → rename → 디렉터리 fsync, 응답 전에), `Witness`(리스너와 연결당 스레드, HMAC 인증, allowed_nodes), `tidemark witness -D <dir>`(witness.conf: listen_addresses, port 5434, secret_file, allowed_nodes, lease_time, lease_margin, failover_allow_data_loss), 노드 쪽 `WitnessClient`(renew/heartbeat, 요청을 보낸 시각을 함께 돌려줌, 실패 시 다음 요청에서 재접속). 테스트: Core 단위 11개, TCP 4개, tests/witness.rs(프로세스 재시작 뒤 상태 유지와 승격). 노드에는 아직 연결하지 않았다. 구현 중 정한 세부는 DESIGN r26.

- `146b8c5` cluster: 운영 노드 연결 — 설정 `witness_address`(있으면 ha 모드; cluster_name과 replication_secret_file 필수, 비밀은 복제 채널과 같은 파일), control 파일에 epoch(오프셋 2128, 0 = lease를 가진 적 없음; 이전 파일은 0으로 읽힘), `cluster::node::acquire`(기동 복구 전에 control 파일의 epoch로 lease 요청; witness에 닿지 못하면 1초마다 다시 시도하고 신호로 끝남; 다른 leader나 거절이면 기동 거부), `LeaseKeeper`(lease 시간의 1/3마다 갱신, 실패 뒤에는 1/10마다; 요청 timeout도 1/3; 갱신마다 `SyncRep::sync_standbys()`를 sync 목록으로 보고; 다른 leader라는 응답이면 lease를 버리고 FATAL 뒤 abort), `LeaseFlush`(토큰이 lease의 epoch인 flush gate). 서버의 운영 노드 경로는 lease를 받은 뒤 갱신 스레드를 먼저 띄우고(복구가 lease보다 길 수 있음) `FencedBackend`로 감싼 저장소로 기동하며, 받은 epoch가 control 파일과 다르면 그것을 첫 쓰기로 기록한다. 테스트: node 단위 4개, 설정 1개, tests/fencing.rs(프로세스: 첫 기동의 epoch 1 기록, 다른 노드 기동 거부, 여러 lease 시간 동안 쓰기, 재시작 시 같은 epoch, witness 종료 뒤 다음 쓰기에서 SIGABRT와 그 커밋이 없는 것, witness 복귀 뒤 복구). 구현 중 정한 세부는 DESIGN r26.

- `c075efe` cluster: 자동 승격과 계획 전환 — 대기 사본은 일관 지점에 닿은 뒤 1초마다 heartbeat(`node::Heartbeats`, flush 위치 포함)를 보내고, Promote 응답을 받으면 함께 온 lease를 바로 갱신하기 시작한 뒤(남은 재생이 lease보다 길 수 있음) 16단계의 승격 절차를 같은 프로세스에서 실행한다. `Standby::promote(Some(epoch))`는 복구 요청 교체와 새 epoch를 control 파일 쓰기 한 번에 기록한다. 정상 종료: 종료 체크포인트 뒤 갱신을 멈추고, sender가 남은 WAL을 보낸 뒤 Resign{이름, epoch, sync 목록, WAL 끝}을 보낸다 — witness는 lease 만료를 기다리지 않고, 그 WAL 끝까지 flush한 sync 대기 사본만 다음 heartbeat에서 승격한다(상태 파일은 그때까지 그대로라 먼저 재기동한 leader는 lease를 되찾는다). sync 강등: `SyncRep`의 대기 사본 집합에 세대 번호를 두고, ha 모드에서는 빈 집합을 witness가 확인(갱신 응답)한 뒤에만 Degraded로 커밋을 푼다; keeper는 집합이 바뀌면 다음 갱신을 기다리지 않고 50ms 안에 보고한다. `tidemark promote`는 설정 파일에 witness_address가 있으면 거절하고, 서버는 ha 모드에서 promote 파일을 무시한다(WARNING). 테스트: witness resign 단위 1개, SyncRep 게이트 1개, node(keeper 보고·resign·heartbeat), tests/fencing.rs 두 번째 시나리오(kill -9 뒤 lease + margin 이후 자동 승격과 커밋 보존, 옛 운영 노드 기동 거부와 새 베이스 백업으로 대기 사본 재구성, 정상 종료에 의한 전환과 make-standby 복귀, 대기 사본 종료 뒤 강등된 커밋). 구현 중 정한 세부는 DESIGN r26.

- `66f36d5` cluster: 통합 테스트와 문서 — tests/fencing.rs에 두 시나리오 추가: kill -STOP으로 얼린 운영 노드 → 대기 사본 자동 승격 → kill -CONT 뒤 옛 운영 노드는 커밋하지 못하고 SIGABRT; failpoint(`fence-checked=wait:파일`, 새 지점 `lease-lost=sleep`)로 fence 검사를 지난 쓰기를 붙잡아 둔 채 전환한 뒤 깨우면 그 쓰기가 옛 운영 노드의 WAL에 그대로 들어가는 것(TOCTOU 한계, 사본을 witness 없이 기동해 확인하고 새 운영 노드에는 없음). docs/SETUP.md에 witness 구성, 자동 승격, 계획 전환, failpoint 사용법.

남은 단위: 없음. 구현 중 정한 세부는 DESIGN r26 [witness 프로토콜과 노드 동작]으로 옮겼다.

1단계 마무리 후보였던 항목은 DESIGN r32 tasks 24~29번으로 옮겼다(pg_catalog는 보류).

## 완료: 3단계 19번 (reader 노드: WAL 인덱스 + 지연 재생)

설계는 DESIGN r27 [reader 노드] (추천대로 정함). reader는 공유 스토리지의 WAL을 직접 읽고 복제 채널로는 위치만 주고받는다(PolarDB 방식).

- `1f498ed` reader: `reader::WalIndex`(페이지 → 레코드 시작 LSN 목록; full page image나 초기화 레코드가 앞선 항목을 대체; 체크포인트 redo로 trim), `reader::redo_for_page`, 복구·대기 사본과 공유하는 `access::redo_page`.
- `2ca651c` reader: 읽기 전용 버퍼 풀(`BufferPool::with_source`, `PageSource`, `apply_if_resident`; dirty 표시와 extend는 동작하지 않음), `reader::LazyReplay`(풀에 없는 페이지는 fetch 때 rebuild 레코드 또는 디스크 + 인덱스의 레코드로 만들고, 풀에 있는 페이지는 레코드가 올 때 따라가기 스레드가 바로 적용), 체크섬 불일치 재읽기(2ms × 50), trim 경쟁 검출(`Pending::floor`), `wal::RecordFetcher`.
- `63fc7cb` reader: `reader::Reader` — `ControlFile::read`로 redo를 찾아 WAL 인덱싱, 따라가기 스레드, 체크포인트 레코드에서 trim, `notify_flushed`/`replayed`/`needed`/`wait_replayed`.
- `75d305a` replication: `Msg::Attach`, sender의 reader 모드(`serve_reader`: flush 위치만 알림, `needed`부터 세그먼트 hold, 동기 대상 아님), `replication::attach::ReaderLink`.
- (이 문서와 같은 커밋) server: `tidemark server -D <공유 디렉터리> --role reader --config <파일>`. 클라이언트는 57P03으로 거절(스냅샷은 21번). tests/standby.rs에 두 프로세스 시나리오(같은 디렉터리의 writer와 reader, writer kill -9 후 재기동, reader 재시작, writer 정상 종료 후 재기동).

남은 단위: 없음.

## 완료: 3단계 20번 (writer의 flush 제약 + reader 지연 한도)

설계는 DESIGN r28 [flush 제약과 reader 지연 한도] (추천대로 정함).

- `a4f1ade` wal: `wal::ReaderSet`(reader별 재생 위치, 최소값 이하 LSN의 페이지만 flush 허용, `wait_for`가 `reader_flush_timeout` 뒤 뒤처진 reader 제외, `reader_max_lag` 초과 시 보고 시점에 제외), 버퍼 풀의 flush 검사와 victim 대기, 체크포인트의 대기 후 재시도, sender의 join/report/leave와 제외된 reader 끊기, reader 보고 주기 10ms, `Reader::future_reads`.
- (이 문서와 같은 커밋) reader: 설정 `reader_flush_timeout`(기본 5s)·`reader_max_lag`(기본 0)를 tidemark.conf로 노출하고 서버가 `ReaderSet::configure` 호출. 안전 지점: 붙은 뒤 writer가 처음 알려 준 flush 위치(`Reader::attached`)까지 재생하면 `Reader::is_safe()`, 연결이 끊기면 해제(`detached`). 제외된 reader는 프로세스를 유지하고 알고 있는 WAL을 따라잡은 뒤 다시 붙는다. 필요한 WAL이 지워졌다는 거절을 받으면 `ReaderLink::failed` → 프로세스가 FATAL로 종료. reader link가 EINTR(SIGCONT)에 연결을 끊던 문제 수정. 테스트: link 단위 3개(안전 지점, 제외 뒤 재부착, WAL 삭제 시 실패), 설정 1개, tests/standby.rs 프로세스 시나리오(kill -STOP으로 얼린 reader가 한도 뒤 제외되고 writer는 계속 진행, kill -CONT 뒤 재부착과 안전 지점).

남은 단위: 없음.

## 완료: 3단계 21번 (running-xacts 기록과 reader 스냅샷, xmin 피드백)

설계는 DESIGN r29 [reader 스냅샷과 xmin 피드백] (추천대로 정함).

- `226fac6` txn: running-xacts 레코드(`txn::RunningXacts`, Xact rmgr info 3, 블록 없음, `next_xid`와 실행 중 xid 목록; redo 없음). `Engine::log_running_xacts`: 체크포인트가 redo 지점을 정한 직후 기록하고(기동·종료 체크포인트 포함), checkpointer가 15초마다(`BackgroundConfig::running_xacts_interval`) 그 뒤로 WAL이 쓰였을 때만 기록 후 flush한다. 테스트: 레코드 단위 3개, 체크포인트의 redo 지점 레코드와 재기동 뒤 빈 목록, 주기 기록과 유휴 시 무기록.

- (이 문서와 같은 커밋) reader: `reader::KnownXids`(WAL을 따라가는 스레드가 유지: 처음 보는 xid까지를 실행 중으로 추가, COMMIT/ABORT로 제거, running-xacts 레코드가 빠뜨린 xid 제거; 안전 지점을 지난 뒤 처음 만난 running-xacts 레코드와 CLOG로 시작), `reader::ReaderTxnManager`(`TransactionManager` 구현: 스냅샷, known xids 우선 뒤 CLOG로 상태 판단, 결과 없이 빠진 xid는 aborted, 쓰기는 `TxnError::ReadOnly`, 피드백용 `oldest_xmin`), `Reader::txn`/`has_snapshots`. `Clog::get`은 페이지 수를 다시 읽는다(writer가 늘린 CLOG). 테스트: known xids 단위 5개, writer와 함께 3개(스냅샷이 커밋·abort를 따라감, 목록보다 앞서 끝난 xid, writer 크래시로 사라진 xid).

- (이 문서와 같은 커밋) sql/catalog/server: reader의 읽기 전용 SQL과 접속. `Catalog`는 `Engine` 대신 버퍼 풀과 `TransactionManager` 위에서 열린다(`Catalog::open_read_only`, `pool()`, `txn_manager()`; `engine()`은 reader에서 `CatalogError::ReadOnly`). `Database::open_reader(reader, opts)`가 reader의 풀과 `ReaderTxnManager`로 세션을 만든다. 세션: INSERT/UPDATE/DELETE, DDL, VACUUM, pg_switch_wal(), tidemark_base_backup()은 25006 "cannot execute X in a read-only transaction"; 질의는 `Reader::begin_read`(WAL을 따라가고 있고, 안전하고, 스냅샷이 있음)를 통과해야 시작하고, 끝난 뒤 `end_read`(여전히 안전하고 그동안 재생 위치보다 새로운 페이지를 읽지 않음)를 통과해야 결과를 돌려준다. 아니면 57P03이고 열린 블록은 실패 상태가 된다. 접속: reader 프로세스가 `Server::bind`로 세션을 받고, `Database::accepting()`이 실패하는 동안은 FATAL 57P03 "the database system is not yet accepting connections"(DETAIL에 이유). pg_current_wal_lsn()은 reader에서 재생 위치. 테스트: sql 단위 3개(writer와 함께: 커밋·롤백·DDL을 따라가는 조회와 인덱스 스캔, REPEATABLE READ 블록의 스냅샷 유지, 쓰기 10종 거절과 블록 실패, 끊긴 reader와 미래 페이지를 읽은 질의의 실패), tests/standby.rs의 reader 프로세스 시나리오에 실제 접속(스냅샷 전 거절, 조회, writer의 미커밋 비가시, DELETE 거절, writer 크래시·재기동 뒤 같은 세션으로 조회).

- (이 문서와 같은 커밋) replication: xmin 피드백과 부착 시 기록. `Msg::Feedback`에 `xmin`(대기 사본은 `Xid::INVALID`). reader link는 열린 스냅샷의 최소 xmin(없으면 지금 잡을 스냅샷의 xmin)을 재생 위치와 함께 보고하고, 값이 바뀌면 다시 보낸다(주기 10ms). writer의 sender는 그 값을 `ProcArray`의 reader별 xmin(`set_remote_xmin`, 연결 id별)에 넣어 `oldest_xmin`(vacuum·autovacuum·카탈로그 vacuum의 horizon)에 반영하고, 연결이 끝나면 지운다(슬롯 없음). 부착 시 기록: reader는 writer의 첫 Keepalive(안전 지점)를 받기 전에는 보고하지 않고, writer는 reader의 첫 보고를 받으면 running-xacts를 기록하고 flush한다 — 기록이 안전 지점 뒤에 오고, reader가 안전 지점을 알고 난 뒤에 읽게 된다. 테스트: ProcArray 1개, link 2개(체크포인트·주기 기록 없이 부착만으로 스냅샷, 재부착 때 새 목록; reader 스냅샷이 writer horizon을 붙잡고 해제·연결 종료 시 풀림), tests/standby.rs의 reader 시나리오는 부착 뒤 5초 안에 스냅샷이 생기는 것을 확인(이전의 "스냅샷 전 거절" 확인은 뺐다).

- (이 문서와 같은 커밋) reader/access/buffer/sql: 재생과 질의의 충돌. 재생은 질의를 기다리지 않고, 질의가 40001 "canceling statement due to conflict with recovery"로 실패한다(열린 블록은 실패 상태). (1) vacuum 충돌: heap PRUNE 레코드의 main data에 "지운 버전을 죽게 만든 가장 새로운 xid"(`heap::prune_conflict_xid`; 아무도 볼 수 없던 버전뿐이면 0)를 싣는다(레코드 형식 변경, redo는 무시). reader의 follow 스레드는 레코드를 적용하기 전에 xmin이 그 xid 이하인 열린 스냅샷을 표시하고(`KnownXids::conflict`/`has_conflict`), 세션은 문장이 끝난 뒤 표시를 확인한다(`Session::checked_for_conflict`; 새 스냅샷은 표시가 없다). (2) DROP 충돌: `WalIndex`가 삭제된 relation을 기억하고(`is_dropped`), `PageSource::dropped`/`LazyReplay::load`와 읽기 전용 풀의 `nblocks`가 그 relation과 없는 파일을 `BufferError::Dropped`로 거절한다(→ 40001). 재생은 pin된 버퍼를 건너뛰고 버린다(`BufferPool::discard_relation_buffers`; 이전에는 재생이 FATAL로 멈췄다). reader는 재생한 DROP의 파일 핸들을 닫는다(`StorageBackend::forget`). 테스트: heap 1개 확장(PRUNE 레코드의 xid), known xids 1개, 풀 1개, 인덱스 1개 확장, sql 2개(vacuum이 지운 행이 필요한 스냅샷의 실패와 새 스냅샷, DROP된 테이블과 pin된 페이지), tests/standby.rs 1개(두 프로세스: reader 스냅샷이 writer의 vacuum을 붙잡았다가 풀림, DROP 충돌 뒤에도 재생 계속). 프로세스 테스트가 찾은 문제: DROP 뒤에도 reader가 열어 둔 파일에서 옛 페이지를 읽어 옛 스냅샷이 0행을 돌려주었다(삭제된 relation을 기억해 거절하도록 고침).

남은 단위: 없음. 설계 세부는 DESIGN r29.

## 완료: 24번 (묵시적 트랜잭션)

설계는 DESIGN r32 ([프로토콜]의 묵시적 트랜잭션).

- (이 문서와 같은 커밋) sql/server: `Session::begin_group`/`end_group`과 `State::Implicit`. simple query 메시지 하나, extended는 첫 Execute부터 Sync까지가 그룹이다. 오류는 그룹의 묵시적 트랜잭션을 롤백하고 idle로(실패 상태 없음), BEGIN은 명시 블록으로 승격, COMMIT/ROLLBACK은 WARNING과 함께 끝내고 뒤 문장은 새 트랜잭션, 여러 문장 메시지의 SET TRANSACTION은 그 트랜잭션에 적용, VACUUM/tidemark_base_backup()은 여러 문장 메시지나 묵시적 트랜잭션 뒤에서 25001. `Session::execute`(내장 API)도 같은 규칙. Sync 뒤 pg_stat_activity를 idle로. 테스트: sql 1개(`implicit_transactions`), tests/server.rs 확장(Sync 전 오류가 앞 Execute를 롤백, Sync 전에는 다른 세션에 보이지 않음). 실제 psql 테스트 통과.

남은 단위: 없음.

## 완료: 23번 (NUMERIC)

설계는 DESIGN r31 (decisions [데이터 타입], [B+Tree]). 사용자가 로드맵 이후 첫 항목으로 선택.

- `2c7c06b` replication: sender가 WAL을 쓰기 전에 `sent`를 갱신 (간헐 실패하던 `streams_the_stored_wal_and_follows_it`의 원인, PROGRESS 재개 지점 5번).
- `40c1748` types: `types::numeric` — PG NumericVar 표현, numeric_in/out, 사칙연산과 나머지(PG 18 스케일 규칙), round/trunc, typmod 적용, 정수·float8 변환, 디스크 long format. 기대값은 PG 18에서 확인.
- `a6190b7` types: 저장 계층 — `DataType::Numeric(typmod)`/`Value::Numeric`, heap varlena, B+Tree 키(dscale 제외), atttypmod, 텍스트·binary 와이어, 파라미터 OID 1700, GROUP BY 키.
- (이 문서와 같은 커밋) sql: 소수 리터럴과 bigint를 넘는 정수 리터럴은 numeric 상수(`Ty::Numeric` 제거), 승격 int4 < int8 < numeric < float8, NUMERIC/DECIMAL(p,s) 컬럼(범위 검사 22023), 저장·명시적 캐스트의 typmod 반올림, 연산 결과는 typmod 없음, 캐스트(정수·float8 ↔ numeric, NaN/Infinity → 정수는 0A000, float8 범위 초과는 22003), sum(int8|numeric)·avg(int4|int8|numeric)는 numeric(정확한 누적), abs/round/trunc, 정수↔numeric FK(키 비교는 typmod 없는 타입으로). r11의 "정수와 소수 리터럴은 float8로 비교" 한계 해소. tests/slt/numeric.slt(PG 18 기대값), sql 단위 테스트 갱신, 실제 psql로 typmod(RowDescription)와 binary bind 확인.

남은 단위: 없음.

## 완료: 3단계 22번 (writer 장애 시 reader 승격)

설계는 DESIGN r30 [reader 승격]: witness가 지시하면 reader가 같은 프로세스에서 일반 기동(크래시 복구)으로 writer가 된다, 새 timeline 없음, WAL의 EPOCH 레코드, witness는 reader를 대기 사본보다 먼저 승격, primary_address 목록.

- 단위 1 `22cb52d` wal/reader: EPOCH 레코드(Xlog rmgr info 4, main data = epoch u64 LE, redo 없음, `wal::record_epoch`). `StartOptions::epoch`가 있으면(ha 모드: 서버가 lease의 epoch를 넘김) `Engine::start_with`가 복구 뒤, 복구 종료 체크포인트 전에 매 기동마다 기록하고 control 파일의 epoch도 그 체크포인트로 기록한다. reader는 본 것 중 가장 높은 writer epoch를 유지한다(`Reader::writer_epoch`: 기동 때 control 파일 값, 이후 EPOCH 레코드). 테스트: recovery 1개(lease 없으면 무기록, 매 기동 기록, redo 지점 앞, control 파일), reader 1개(control 파일과 WAL에서 배움).

- 단위 2 `51eb377` cluster/replication: `Msg::Beat`에 `reader`(공유 스토리지의 reader). `Core::reader_beat`: lease와 margin이 지나면 처음 요청한 reader를 승격한다(sync 목록·WAL 위치 무관, resign 뒤에는 즉시). 대기 사본은 lease 시간 안에 heartbeat한 reader가 있으면 승격되지 않는다. reader를 승격할 때는 옛 leader의 sync 목록을 그 reader의 첫 갱신까지 유지한다(스토리지 고장으로 reader가 갱신 전에 실패하면 lease 만료 뒤 sync 대기 사본이 승격). `WitnessClient::reader_heartbeat`, `Heartbeats::start_reader`. 테스트: witness 3개(reader 우선, reader가 사라진 뒤의 대기 사본과 갱신 전후 차이, resign 뒤 즉시), node 1개(TCP로 reader가 sync 대기 사본보다 먼저 지시받음), 프로토콜 roundtrip 확장.

- 단위 3 `44bce8d` main: witness_address가 있는 reader 프로세스는 기동 때부터 `Heartbeats::start_reader`로 heartbeat한다. 승격 지시를 받으면(재생·link 실패보다 먼저 확인) 첫 갱신을 보내 확인받고(실패하면 승격 실패로 종료), lease 갱신 스레드를 시작한 뒤 link·세션·listener·reader를 내리고 같은 프로세스에서 `primary()`로 기동한다(공유 디렉터리의 크래시 복구, 같은 timeline, reader의 설정 파일 그대로; control 파일 epoch와 EPOCH 레코드 기록). reader의 세션은 끊긴다. 테스트: tests/fencing.rs 1개(witness + writer + reader 세 프로세스: 미커밋 트랜잭션을 남긴 writer를 kill -9 → lease와 margin 뒤 reader가 epoch 2의 writer가 됨, 커밋된 행만 보이고 쓰기 가능, 새 timeline 없음, 옛 writer의 writer 기동은 거절, 옛 writer가 reader로 다시 붙어 새 writer를 따라감).

- 단위 4 `731dc8d` replication/server: `primary_address`는 쉼표로 구분한 목록을 받는다(reader와 대기 사본 공통). 연결은 지난번 주소의 다음 주소부터 차례로 시도한다(`receiver::connect`의 `turn`; 연결은 되지만 writer가 아닌 노드가 다른 주소를 가리지 않게 세션이 끝날 때마다 넘긴다). `Msg::Keepalive`에 writer의 `epoch`(control 파일 값, fencing 없으면 0). reader link는 keepalive마다, 그리고 붙어 있는 동안 10ms마다 그 epoch가 `Reader::writer_epoch()`보다 낮으면 연결을 끊고(안전 지점 해제) 다음 주소로 간다. 대기 사본은 epoch를 보지 않는다. 테스트: 설정 1개 확장, 프로토콜 roundtrip, link 1개(없는 주소·옛 epoch의 writer·새 writer 목록에서 새 writer에 붙어 머무름), tests/fencing.rs 1개(witness + writer + reader 둘: writer를 kill -STOP → reader 하나만 승격, 다른 reader는 WAL의 epoch 2를 보고 얼어 있는 writer를 떠나 새 writer에 붙어 따라감, kill -CONT 한 옛 writer는 SIGABRT, 그 INSERT는 없음). tests/fencing.rs의 공유 디렉터리 준비를 `SharedCluster`로 묶었다.

- 단위 5 (이 문서와 같은 커밋) 테스트/문서: tests/fencing.rs 1개(witness + 공유 디렉터리의 writer와 reader + 자기 저장소의 동기 대기 사본: writer를 kill -9 → 동기 대기 사본이 아니라 reader가 승격, 대기 사본은 주소 목록에서 새 writer를 찾아 timeline 1 그대로 이어 받음, 새 writer도 kill -9 → reader가 없으므로 대기 사본이 epoch 3으로 승격하고 두 writer의 커밋이 모두 있음, 미커밋 행은 없음). WAL 수신기 로그가 주소 목록 전체가 아니라 실제로 붙은 주소를 찍도록 고쳤다. docs/SETUP.md에 "writer 장애 시 reader 승격" 절.

22번의 한계: 승격하는 reader의 세션은 끊긴다(PolarDB는 유지). 전환 시간은 lease 만료 대기에 크래시 복구 시간을 더한 것이다(버퍼 풀을 이어 쓰지 않는다). 스토리지 레벨 fencing이 없어, fence 검사를 지난 뒤 멈췄던 옛 writer의 쓰기 하나는 공유 스토리지에 떨어질 수 있다(18번의 TOCTOU 창; 공유 스토리지에서는 새 writer의 데이터를 덮을 수 있다). 새 EPOCH 레코드를 읽기 전의 reader는 깨어난 옛 writer에 잠깐 붙을 수 있다. 대기 사본은 writer의 epoch를 보지 않는다: 얼어 있는 옛 writer와의 연결이 수신 timeout으로 끊긴 뒤 다음 주소로 가는 경로는 시험하지 않았다. 새 writer의 주소 등록소가 없어 primary_address 목록에 없는 노드는 찾지 못한다. 공유 스토리지 자체가 고장이면 reader가 먼저 승격해 실패하고, 대기 사본은 그 reader의 lease까지 지난 뒤 승격한다(witness 단위 테스트만 있고 프로세스 테스트는 없다). reader가 둘 이상일 때 대기 사본까지 있는 구성, 승격한 대기 사본 쪽으로 공유 스토리지 노드들을 되돌리는 절차는 시험하지 않았다.

## 이전 단계에서 넘어온 한계와 미결 사항

- reader(19~21번): 읽기 전용 질의만 받는다. 붙어 있지 않거나 안전 지점 전인 reader, 그리고 얼었다 깨어나 끊긴 것을 아직 모르는 reader는 재생 위치보다 새로운 페이지를 디스크에서 읽을 수 있다: 그런 질의는 57P03으로 실패한다(검사는 문장 단위이고 미래 페이지 수는 reader 전체의 것이라, 다른 세션이 읽은 미래 페이지로도 실패한다; primary_address 없는 reader는 접속을 받지 못한다). 붙은 뒤 안전 지점까지 재생하고 writer가 부착 때 기록한 running-xacts를 읽을 때까지 접속을 거절한다. writer의 vacuum은 reader가 보고한 xmin을 지키지만, 보고가 닿기 전(부착 직후, 끊겨 있던 동안)에 horizon이 이미 지나간 튜플은 지워질 수 있다: 그 튜플이 필요한 스냅샷의 문장은 40001(recovery conflict)로 실패한다. 충돌 검사는 문장이 끝난 뒤 한 번이라 긴 문장은 끝까지 돈 뒤 실패한다(PG는 도중에 취소). 재생은 질의를 기다리지 않는다(max_standby_streaming_delay 같은 유예 없음). writer가 DROP한 테이블을 옛 스냅샷으로 읽는 문장도 40001이고, writer가 파일을 지운 뒤 reader가 그 커밋을 재생하기 전의 짧은 순간에는 아직 DROP을 모르는 새 스냅샷의 문장도 같은 오류를 받을 수 있다(다시 시도하면 된다). reader는 삭제된 relation의 id를 재시작 전까지 기억한다(DROP 하나에 4바이트). writer의 CREATE INDEX는 이미 죽은 버전을 색인하지 않으므로, 그 버전이 보이는 reader 스냅샷이 새 인덱스로 찾으면 빠질 수 있다(PG의 indcheckxmin에 해당하는 처리 없음; 확인하지 않음). 떠나 있는 reader의 xmin은 잡아 두지 않는다(슬롯 없음). 오래 열린 reader 스냅샷은 writer의 vacuum을 그만큼 막는다(PG hot_standby_feedback과 같음; 한도 없음). writer 종료 중에 붙은 reader 때문에 종료 체크포인트 뒤에 running-xacts 레코드가 쓰일 수 있다(다음 기동이 그 위치부터 다시 쓴다; 확인하지 않음). Describe(extended 프로토콜)는 안전 검사 없이 카탈로그를 읽는다. reader의 pg_stat_activity·pg_locks는 그 reader의 세션만 보이고, 테이블 통계(pg_stat_user_tables)는 writer의 메모리에 있어 reader에서는 writer의 값을 보여 주지 않는다. 제외 통지는 유실될 수 있다(끊김으로 처리). 제외 판단은 재생 위치만 본다(reader의 질의 부하는 모름). 시작한 timeline에 머문다(reader 승격은 timeline을 바꾸지 않는다; 공유 디렉터리의 timeline이 바뀌면 reader를 다시 띄운다). writer에 붙지 않은(primary_address 없음, 또는 끊긴) reader가 필요한 WAL 세그먼트는 보존되지 않는다: 인덱스가 가리키는 레코드가 지워졌으면 그 페이지 load가 오류이고, 아직 읽지 않은 세그먼트가 지워졌으면 알아채지 못하고 멈춘다(primary_address가 있으면 다시 붙을 때 거절되어 FATAL로 끝나고, 재시작하면 새 redo부터 다시 시작). reader도 max_wal_senders 한 자리를 쓴다. pg_stat_replication에서 대기 사본과 구분되는 컬럼이 없다(application_name으로 구분). `--role`은 writer와 reader만 받는다(대기 사본은 control 파일이 정한다).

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
- NUMERIC(r31, 23번): DETAIL 줄 없음(SqlError에 DETAIL 필드가 없다). 입력의 `0x`/`0o`/`0b` 접두사 없음. 수만 자리끼리의 나눗셈은 느리다(digit마다 이진 탐색). 함수는 abs/round/trunc만 (sqrt, power, ln, exp, ceil, floor, div, mod() 함수형, to_char 없음). `round(x)`/`trunc(x)`의 정수·unknown 인자는 PG처럼 float8 버전.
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
- smgr DROP 레코드 없음.
- 복제 모드(r24): 동기 대상은 따라잡은 대기 사본 중 아무나 하나(이름별 우선순위 없음). 커밋 대기는 취소할 수 없다(문장 취소 없음; sync_strict는 대기 사본을 붙이거나 서버를 종료해야 풀린다). 기다리던 중 운영 노드가 죽으면 그 커밋은 재기동 뒤 로컬에 커밋되어 있다(PG와 같음). 강등된 동안의 커밋은 대기 사본에 없을 수 있다. replication_mode는 재시작해야 바뀐다.
- fencing(r25, 18번 단위 3까지): 검사는 StorageBackend를 지나는 쓰기만 본다 — 아카이브 디렉터리와 베이스 백업 디렉터리 쓰기는 검사하지 않는다(옛 운영 노드의 아카이브는 r17의 내용 비교가 검출). 대기 사본은 lease 없이 쓴다(받은 WAL의 재생). lease 없이는 종료 체크포인트도 쓰지 못해, witness가 죽은 채 lease가 만료된 운영 노드의 정상 종료는 abort로 끝난다(다음 기동이 복구). ha 모드에서는 수동 승격이 없다(`tidemark promote` 거절, promote 파일 무시): 전환은 운영 노드의 정상 종료로 한다. 따라서 sync 대기 사본이 붙은 운영 노드는 설정 변경을 위한 재시작도 전환이 된다. 대기 사본의 heartbeat 주기는 1초 고정이다. witness가 재시작하면 sync 목록과 resign을 잊어, leader가 다시 갱신할 때까지 자동 승격이 없다. 강등 확인을 기다리는 커밋은 witness에 닿지 못하면 lease 만료(다음 쓰기의 abort)까지 풀리지 않는다.
- 전환(r22, r23): 수동만(자동 전환과 fencing은 18단계). pg_rewind 없음: 크래시한 옛 운영 노드와 분기점을 넘은 대기 사본은 새 베이스 백업으로 만든다. 실행 중 primary_address 변경 없음(재시작). 운영 노드의 종료는 연결된 대기 사본만 기다린다. replay_lsn 피드백은 메시지에 답할 때만 가서 한가한 운영 노드에서는 keepalive 주기만큼 늦다.
- 백업·PITR(r16): 베이스 백업은 서버 쪽 디렉터리에만 쓴다(네트워크 백업은 15단계 이후), 한 번에 하나. pg_current_wal_lsn()·pg_switch_wal()은 pg_lsn이 없어 text. `SELECT tidemark_base_backup('x')`는 PG의 레코드 한 컬럼 대신 세 컬럼. 아카이브 복구 중 세그먼트는 아카이브를 우선한다. 아카이브 정리(오래된 세그먼트 삭제)는 운영자가 한다. `--archive` 없이 복원한 두 클러스터는 같은 timeline이 될 수 있다 (같은 아카이브에 쓰면 r17로 검출만 함).
- WAL: insert lock 하나, flush 시 버퍼 복사, 메모리 버퍼 상한 없음.
- 버퍼 풀 크기 검사는 세션당 16 pin 추정에 기댄다 (측정한 상한 아님; B+Tree insert는 레벨당 약 2개 pin).
- (20번에서 해소) ha 모드에서 모든 victim의 flush가 보류될 때의 동작.
- 관측성: 자체 stderr 로그(r15). tracing 도입 여부는 open_questions에 남아 있다.
- 복제(r19~r21): async만 (sync는 17단계). 전송은 암호화하지 않는다. 슬롯 없음: 끊긴 대기 사본의 세그먼트는 보존하지 않고, 실행 중인 대기 사본은 아카이브로 출처를 바꾸지 않는다(재시작 필요). 대기 사본은 읽기 질의를 받지 않는다(hot standby는 3단계). 대기 사본 쪽 아카이브·연쇄 복제 없음. restartpoint 동안 재생이 멈춘다. pg_stat_replication의 LSN은 text이고 sender는 pg_stat_activity에 없다.
- 서버(r15): trust만, SSL 없음(거절), 프로토콜 3.0만. CancelRequest는 효과 없음(실행 중 문장 중단 불가, statement_timeout은 0만). COPY 없음. pg_catalog 없음(psql `\d`, JDBC 메타데이터 조회 불가). Bind마다 다시 바인딩·계획(계획 캐시 없음). 파라미터 타입은 추론하지 않음(ParameterDescription은 지정 없으면 text). 완료된 포털 재실행은 EmptyQueryResponse. 남은 행이 정확히 max_rows면 PG와 달리 바로 CommandComplete.
- `listen_addresses='*'`는 0.0.0.0만 받는다 (IPV6_V6ONLY를 설정할 수 없어 [::] bind가 실패, 로그만 남김). startup의 알 수 없는 파라미터는 FATAL 42704. database/user 이름은 검사하지 않음.
- SET은 롤백되지 않음, SET LOCAL과 SHOW ALL 없음. pg_locks의 FK 키 잠금은 locktype 'key'(PG에 없음). pg_stat_activity에 backend_type 등 없음. 내장 세션(db.session())도 목록에 보인다.
- 종료 시 실행 중인 문장은 끝날 때까지 최대 5초 기다리고, 그 뒤에는 남겨 둔 채 체크포인트 후 종료 (미완료 트랜잭션은 다음 기동 시 복구가 abort).
- 커밋 `f6fbe37`은 컴파일되지 않는 tests/psql.rs를 담았다 (검사 실패를 확인하지 않고 커밋; 다음 커밋 `ce2a1ab`이 수정).
