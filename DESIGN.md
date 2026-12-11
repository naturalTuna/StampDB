# 설계 문서 (Single Source of Truth)

이 문서는 채팅(설계 리뷰)과 Claude Code(구현) 양쪽에서 같은 내용으로 사용한다.
decisions의 변경은 채팅 리뷰를 거친 뒤에만 반영하고, 반영 시 아래 변경 이력에 남긴다.

## 변경 이력
- r33 (2026-12-11)
  - [수정] [인증과 접속]: "trust만"과 allowed_clients(r15)를 SCRAM-SHA-256 인증, 사용자 카탈로그 sys_user, ROLE/USER DDL과 superuser 검사, 접속 규칙 파일 access.conf로 대체 (25단계; 구현 중 추천대로 정함, docs/notes.md에서 이동). PG(pg_authid + pg_hba.conf), Oracle(데이터 사전 사용자 + listener valid node checking), MySQL(user@host 계정)과 비교.
  - [수정] [서버 실행]: 설정에서 allowed_clients 제거, initdb에 -U/--pwfile/--auth와 기본 access.conf.
  - r15의 접속 제어 항목은 이 개정으로 대체된다.
- r32 (2026-12-09)
  - [추가] tasks에 로드맵 이후 항목 24~29번(사용자 지시: PG 복제가 아니라 자체 DB를 서비스 수준으로 만들고 상용·오픈소스 DB와 비교하는 방향): 묵시적 트랜잭션, SCRAM-SHA-256 인증, 카탈로그 조회 뷰 + SHOW TABLES/DESCRIBE, 문장 취소 + statement_timeout, 패키징, 비교 벤치마크.
  - [수정] [프로토콜]: 블록 밖의 문장은 메시지 그룹(simple query 메시지 하나, extended는 Sync까지) 단위의 묵시적 트랜잭션을 공유한다 (24단계, PG와 같음). 이전의 "Execute마다 자동 커밋"을 대체.
- r31 (2026-12-09)
  - [추가] NUMERIC 세부(23단계): PG NumericVar 표현과 정규화, 디스크는 PG long format, PG 18 numeric.c의 연산 규칙, 입력 문법(`_` 허용, 진법 접두사 제외), float8 변환, NUMERIC(p,s) typmod, 인덱스 키 인코딩(dscale 제외). decisions [데이터 타입] 참고. (구현 중 추천대로 정함, docs/notes.md에서 이동)
  - [추가] tasks에 로드맵 이후 항목 23번(NUMERIC).
  - [수정] [SQL 실행]의 r11 임시 규칙(NUMERIC 전 소수 리터럴은 float8 문맥만, numeric 결과는 0A000)을 끝내고 PG 타입 규칙(리터럴, 승격, sum/avg 결과 타입)으로 바꾼다.
- r30 (2026-12-09)
  - [추가] reader 승격(22단계): witness 지시로 같은 프로세스에서 크래시 복구를 거쳐 writer로 기동, 새 timeline 없음, WAL의 EPOCH 레코드, witness의 reader heartbeat와 reader 우선 승격(대기 사본은 reader가 없을 때만), 승격 전 갱신으로 확인, primary_address 주소 목록과 Keepalive의 epoch로 새 writer 찾기. ha_and_backup_design [reader 승격] 참고. (구현 중 추천대로 정함, docs/notes.md에서 이동)
  - [수정] [전환과 fencing]의 "승격 시 timeline 증가"는 대기 사본 승격에 한정한다. r25의 "WAL의 epoch는 22번에서" 한계를 EPOCH 레코드로 해소.
- r29 (2026-12-09)
  - [추가] reader 스냅샷과 xmin 피드백(21단계): running-xacts 레코드와 기록 시점, reader의 알려진 xid와 준비 조건, reader 트랜잭션 관리자, 읽기 전용 질의(25006, 문장 단위 57P03), Feedback의 xmin, 복구 충돌(40001: vacuum이 지운 행, drop된 relation). ha_and_backup_design [reader 스냅샷과 xmin 피드백] 참고. (구현 중 추천대로 정함, docs/notes.md에서 이동)
  - [수정] heap PRUNE 레코드에 main data(충돌 기준 xid)를 추가한다.
- r28 (2026-12-09)
  - [추가] flush 제약과 reader 지연 한도(20단계): ReaderSet, 보류된 victim과 체크포인트의 대기, reader_flush_timeout·reader_max_lag에 의한 제외, 안전 지점, 제외된 reader의 재합류, WAL이 없을 때의 종료. ha_and_backup_design [flush 제약과 reader 지연 한도] 참고. (구현 중 추천대로 정함, docs/notes.md에서 이동)
  - [수정] flush 제약의 대상은 붙어 있는 reader다. docs/notes.md의 미결 "모든 victim의 flush가 보류될 때"는 제한 시간 대기 뒤 제외로 정한다.
- r27 (2026-12-09)
  - [추가] reader 노드(19단계): 공유 스토리지에서 WAL을 직접 읽고 채널은 위치만, 쓰지 않는 reader와 읽기 전용 풀, WalIndex와 trim, 상주 페이지 즉시 적용, Attach 메시지, `--role reader`. ha_and_backup_design [reader 노드] 참고. (구현 중 추천대로 정함, docs/notes.md에서 이동)
  - [수정] [공유 스토리지에서 writer/reader 조율]의 지연 재생: 풀에 있는 페이지에는 바로 적용하고, 풀에 없는 페이지만 지연 재생한다.
- r26 (2026-12-09)
  - [추가] witness 프로토콜과 노드 동작(18단계 보충): lease 시간의 출처와 갱신 주기, 요청-응답 교환, 갱신 승인 조건, 첫 leader의 epoch, 재지시, 노드 이름과 비밀, 운영 노드 기동과 lease 상실, 대기 사본 heartbeat와 승격 시 epoch 기록, resign(계획 전환), ha 모드의 수동 승격 거절, 강등 확인. ha_and_backup_design [witness 프로토콜과 노드 동작] 참고. (구현 중 추천대로 정함, docs/notes.md에서 이동)
- r25 (2026-12-07)
  - [수정] open_questions "다중 서버 공유 스토리지 방식과 스토리지 레벨 fencing 방식"의 결정 시점을 "18단계 전"에서 "실제 다중 서버 배포 전"으로 옮긴다 (답변: 추천 A). 18단계는 한 서버의 프로세스들로 epoch + lease와 witness를 구현하고, 스토리지 레벨 fencing은 fencing 토큰을 연결 지점으로 남긴다.
  - [추가] fencing과 자동 전환(18단계) 세부: witness가 주는 lease, 쓰기 직전 검사와 abort, lease 시간, witness 프로세스와 상태 파일, 자동 승격 규칙(동기 상태였던 대기 사본만), 자체 failpoint. ha_and_backup_design [fencing과 자동 전환 세부] 참고. (답변: 추천)
- r24 (2026-12-07)
  - [이동] open_questions "목표 RPO/RTO" → decisions [복제 모드] (답변: 추천 A). 기본 복제 모드는 sync(평상시 RPO 0, 대기 사본 장애 시 async로 강등해 쓰기 유지), RTO 목표는 30초 안팎. lease 시간은 18단계에서 이 목표로 정한다.
  - [추가] sync / sync_strict(17단계) 세부: 커밋 대기 위치, 따라잡은 대기 사본 중 하나의 flush 응답, sync의 강등(연결 종료 또는 sync_timeout)과 자동 복귀, sync_strict의 대기와 종료 시 해제, 설정 replication_mode·sync_timeout, pg_stat_replication sync_state. (답변: 추천)
  - [수정] r22 문구를 구현에 맞춤: 새 timeline으로의 세그먼트 복사는 로컬 WAL 끝이 분기 세그먼트 안일 때만 하고, sender는 History를 보낸 뒤 연결을 닫는다 (docs/notes.md 제안).
- r23 (2026-12-07)
  - [수정] 승격(16단계) 세부: `tidemark promote`는 control 파일의 복구 요청이 사라질 때까지(승격 완료) 기다린다. 서버 기동 시 남아 있던 promote 파일은 지운다. 승격이 남기는 End 요청의 목표 timeline은 현재 timeline으로 고정한다. 일관 지점 전의 승격은 거절한다. (답변: 추천)
- r22 (2026-11-30)
  - [추가] 수동 전환과 timeline(16단계): timeline history 파일, history를 따라 세그먼트를 고르는 읽기, 복구 목표 timeline(기본 latest), `tidemark promote`(promote 파일, 프로세스 안에서 운영 노드로 전환), 새 timeline을 따라가는 대기 사본(History 메시지, 분기점 검사), `tidemark make-standby`. ha_and_backup_design [전환과 timeline] 참고. (답변: 추천)
  - [수정] 백업에서의 복구가 분기할 때 이전 timeline의 로컬 세그먼트는 분기 세그먼트부터만 지운다 (그 앞은 체크포인트가 지움). history 부재 한계 삭제.
- r21 (2026-11-30)
  - [추가] pg_stat_replication(운영 노드): 연결된 대기 사본마다 한 행, 조회 시 sender 상태로 계산하는 가상 relation. ha_and_backup_design [WAL 스트리밍 복제] 참고.
  - [추가] 뒤처진 대기 사본: 실행 중에는 아카이브로 WAL 출처를 바꾸지 않고, 재시작하면 기동 재생이 아카이브에서 따라잡는다. 대기 사본 쪽 아카이브는 r20대로 이후로 미룬다. (docs/notes.md 제안, 답변: 추천)
- r20 (2026-11-30)
  - [추가] 대기 사본 기동: `tidemark restore -B <백업> -D <dir> [--archive <dir>] --standby`가 복구 요청 Standby를 기록하고(복구는 실행하지 않음) `tidemark server`가 그 요청을 보면 대기 사본으로 기동한다. 대기 사본은 클라이언트 포트를 열되 모든 접속을 startup 뒤 FATAL 57P03으로 거절한다(hot standby 없음). 대기 사본 설정 primary_address, wal_receiver_timeout, wal_retrieve_retry_interval, cluster_name. ha_and_backup_design [WAL 스트리밍 복제] 참고.
- r19 (2026-11-30)
  - [추가] WAL 스트리밍 복제(15단계, async)의 채널과 sender: 별도 복제 포트와 자체 이진 프레임, 연결 직후 HMAC 상호 인증(r16), 시작 요청(timeline, 시작 LSN), 저장된 WAL 바이트 그대로 전송, keepalive와 대기 사본 피드백(flush/재생 위치), 연결 중에만 유지하는 세그먼트 hold(슬롯 없음), wal_sender_timeout, 종료 시 남은 WAL 전송 후 대기 사본 flush를 잠시 기다림. ha_and_backup_design [WAL 스트리밍 복제] 참고.
  - [추가] 운영 노드 복제 설정: max_wal_senders(기본 0 = 끔), replication_port(기본 5433, listen_addresses의 주소), replication_secret_file(max_wal_senders > 0이면 필수), allowed_standbys, wal_sender_timeout(기본 60s). 비밀 파일 권한 검사, keepalive 간격.
  - [추가] 대기 사본 모드: 대기 사본 상태는 control 파일의 복구 요청(종류 Standby)으로 영속한다. 대기 사본은 운영 노드의 timeline에 머물고 WAL을 쓰지 않으며, 받은 WAL을 끝없이 재생한다.
  - [추가] 대기 사본 restartpoint: 체크포인트 레코드를 재생한 뒤 checkpoint_timeout마다와 정지 시, 재생 스레드가 직접 페이지를 쓰고 control 파일의 체크포인트를 옮기고 오래된 세그먼트를 지운다.
- r18 (2026-11-30)
  - [수정] 프로젝트 이름을 mydb에서 Tidemark로 바꾼다: 크레이트·바이너리 `tidemark`, 설정 파일 `tidemark.conf`, SQL 함수 `tidemark_base_backup(label)`, version() 문자열, 내장 세션의 기본 사용자·DB 이름, 테스트 환경 변수(`TIDEMARK_*`). 이전 이력 항목의 이름은 당시 기록 그대로 둔다.
- r17 (2026-11-30)
  - [수정] archiver: 아카이브에 같은 이름의 세그먼트가 이미 있으면 크기만 보고 건너뛰지 않고 내용을 비교한다. 같으면 건너뛰고, 다르면 덮어쓰지 않고 오류를 로그로 남기며 그 세그먼트부터는 로컬에 보존한다 (docs/notes.md의 아카이브 충돌 항목, 답변: 추천 (a)).
- r16 (2026-11-30)
  - [이동] open_questions "복제/witness 채널의 인증" → decisions (답변: 추천 B). 공유 비밀 HMAC 챌린지-응답 + IP 목록. 구현은 그 채널이 생기는 15단계.
  - [추가] WAL 세그먼트 전환(SWITCH 레코드)과 pg_switch_wal(), pg_current_wal_lsn().
  - [추가] WAL 아카이브: 내장 archiver 스레드가 다 쓴 세그먼트를 archive_dir로 복사 (archive_command 없음), 아카이브 전 세그먼트는 체크포인트가 지우지 않음, archive_timeout, 종료 시 세그먼트 전환 후 아카이브.
  - [추가] 베이스 백업: 서버 쪽 함수 mydb_base_backup(label)이 backup_directory/label에 데이터 파일 + 필요한 WAL + control 파일을 쓴다 (자체 완결, 복원만으로 일관됨).
  - [추가] 복원과 PITR: `mydb restore` 서브커맨드, 복구 요청과 백업 끝 LSN을 control 파일에 기록, 목표(LSN/xid/시각/끝), 끝나면 새 timeline.
  - [수정] 커밋/abort WAL 레코드에 커밋 시각(2000-01-01 기준 마이크로초, UTC)을 넣는다. control 파일 버전 2 (이전 클러스터는 기동 거부).
- r15 (2026-11-29)
  - [추가] 서버 실행: 단일 바이너리 `mydb`의 `initdb`/`server` 서브커맨드, 데이터 디렉토리의 `mydb.conf`(PG `키 = 값` 형식)와 `-c` 덮어쓰기, 설정 목록과 기본값, shared_buffers와 max_connections의 기동 시 검사.
  - [추가] 프로토콜 범위: v3.0(상위 minor는 NegotiateProtocolVersion), SSL/GSS 거절, trust, simple query, extended query(텍스트·바이너리 형식, 파라미터는 바인딩 시 리터럴로 치환, max_rows 지원), Sync까지 오류 후 건너뜀, CancelRequest는 받되 효과 없음.
  - [추가] 접속 제어: loopback은 항상 허용, 그 밖은 allowed_clients(IP/CIDR 목록)에 맞을 때만 (그 외 28000), max_connections 초과 시 53300.
  - [추가] 세션 설정 SET/SHOW/RESET(고정 목록, 비트랜잭션), version(), pg_stat_activity, pg_locks.
  - [추가] 종료: SIGINT/SIGTERM에 새 접속 중단 → 세션에 57P01 후 소켓 종료 → 체크포인트 → 종료.
  - [추가] 관측성 중 로그는 의존성 없는 자체 stderr 로거(시각, 수준, 세션 pid)로 시작한다. tracing 도입은 open_questions에 남긴다.
- r14 (2026-11-28)
  - [추가] 테이블 통계: 메모리 기반 테이블별 카운터(삽입/수정/삭제 수, 살아 있는/죽은 튜플 수, vacuum 시각·횟수), 트랜잭션 종료 시 PG 규칙으로 반영, 재시작 시 초기화, 시스템 테이블 포함.
  - [추가] SQL VACUUM 명령(테이블 목록 또는 전체, 트랜잭션 블록 안에서는 25001, 옵션 미지원), vacuum 후 살아 있는/남은 죽은 튜플 수로 통계 갱신.
  - [추가] autovacuum: 백그라운드 스레드 하나, naptime 마다 임계식(50 + 0.2 × 살아 있는 튜플)을 넘은 테이블을 vacuum, 테이블 lock을 즉시 못 얻으면 건너뜀, 삽입 기반 autovacuum 없음.
  - [추가] 통계 뷰 pg_stat_user_tables(일부 컬럼)를 읽기 전용 가상 relation으로 노출. pg_stat_activity, pg_locks는 13단계. (open_questions 관측성 항목 중 통계 뷰 부분, 답변: 추천)
  - [수정] 플래너 통계(행 수, 컬럼 분포)는 12단계에 넣지 않는다. 규칙 기반 플래너는 비용 기반 플래너(ANALYZE 포함, 단계 미정) 전까지 유지.
- r13 (2026-11-27)
  - [추가] 키 잠금: lock manager의 Key 태그(unique 인덱스, 인코딩된 키), 트랜잭션 종료까지 유지, 자식 Share / 부모 삭제·키 변경 Exclusive, deadlock 검출 공유, 상한(기본 100만 키) 초과 시 53200.
  - [추가] FK 검사: NO ACTION과 RESTRICT는 같게 행 단위 즉시 검사, 부모 쪽 참조 확인은 자식 인덱스(있으면) 또는 seq scan, 자식 인덱스 강제 생성 없음, SI에서 스냅샷 이후 커밋된 행이 관련되면 직렬화 오류.
  - [이동] open_questions의 FK CASCADE / SET NULL(답변: 바로)을 decisions로 이동: 11단계에서 NO ACTION 다음에 구현, SET DEFAULT도 포함.
- r12 (2026-11-27)
  - [추가] 제약 카탈로그 sys_constraint(PG pg_constraint 대응), CHECK 식은 SQL 텍스트로 저장해 사용 시 다시 바인딩, NOT NULL은 attnotnull, PK는 unique 인덱스 + NOT NULL + indisprimary.
  - [추가] 10단계 범위: CREATE TABLE의 컬럼/테이블 제약과 DEFAULT(SQL 텍스트로 저장). ALTER TABLE ADD/DROP CONSTRAINT는 이후.
- r11 (2026-11-27)
  - [추가] SQL 실행: 9단계 SQL 범위, 규칙 기반 플래너, 메모리 내 hash join/집계/정렬(spill 없음), PG 텍스트 출력 형식, PG 타입 규칙과 NUMERIC 전까지의 처리.
  - [추가] sqllogictest 기대값은 개발 VM의 사용자 디렉터리에 소스 빌드한 PostgreSQL 18(C locale)로 생성한다.
- r10 (2026-11-27)
  - [추가] 카탈로그: 내부 이름 sys_class/sys_attribute/sys_index (pg_catalog는 이후 뷰), 처음에는 캐시 없이 MVCC 조회.
  - [추가] 이름 중복은 sys_class(relname) unique 인덱스로 막는다. 이를 위해 10단계의 B+Tree unique 검사를 8단계에 앞당겨 구현한다.
  - [추가] Xid(1)은 항상 커밋된 부트스트랩 xid, 일반 xid는 2부터.
  - [추가] 파일 삭제는 PG pending deletes 방식. OID는 16384부터 카운터 하나(relfilenode = oid), control 파일과 NEXTOID WAL로 보존.
  - [추가] CREATE INDEX는 테이블 Share lock (CONCURRENTLY 미지원).
- r9 (2026-11-27)
  - [이동] open_questions의 DDL 트랜잭션성을 decisions로 이동: PG처럼 트랜잭션 DDL, 카탈로그는 MVCC 테이블.
- r8 (2026-11-27)
  - [추가] vacuum: 트랜잭션별 스냅샷 xmin 등록으로 horizon 계산, ShareUpdateExclusive 테이블 lock.
  - [추가] FSM은 vacuum이 갱신하는 메모리 기반(영속화·WAL 없음).
  - [추가] B+Tree 페이지 삭제는 부모에 형제가 있고 가장 오른쪽이 아닌 빈 leaf만. 삭제된 페이지는 당분간 재사용하지 않음.
- r7 (2026-11-27)
  - [추가] CLOG는 버퍼 풀을 쓰는 전용 relation에 둔다. 커밋 레코드 flush 후 CLOG 비트 설정, 체크포인트 후 첫 변경은 FPI.
  - [추가] 테이블 lock은 PG의 8가지 모드와 충돌표.
  - [추가] 행 갱신 대기는 xmax 트랜잭션 종료를 기다린 뒤 재시도 (튜플 lock 없음).
  - [추가] xid는 첫 쓰기 시 발급, lock 소유자는 트랜잭션별 TxnId.
  - [추가] 동기 커밋만 지원. SAVEPOINT/하위 트랜잭션은 이번 범위 밖.
- r6 (2026-11-27)
  - [추가] WAL 레코드는 연산 단위 physiological 방식 (PG 방식, rmgr별 redo 함수).
  - [추가] critical section 오류와 fsync 실패 시 프로세스 abort 후 WAL 복구 (PG PANIC, data_sync_retry=off).
  - [추가] control 파일은 4KB 블록 두 개를 번갈아 쓰고 CRC + 일련번호로 최신 유효본을 고른다.
  - [추가] WAL 세그먼트는 재활용하지 않는다 (삭제 후 0으로 채운 새 세그먼트 생성). 세그먼트 16MB, 파일 이름에 timeline 포함.
  - [추가] kill -9 테스트는 통합 테스트가 자기 자신을 작업 모드로 재실행하는 방식.
- r5 (2026-11-27)
  - [추가] B+Tree 키는 memcomparable 인코딩(바이트 비교 = 타입 순서)으로 저장하고 memcmp로 비교.
  - [추가] B+Tree 엔트리 키 끝에 heap TID를 붙여 모든 엔트리를 고유하게 함.
  - [추가] NULL도 색인하며 NULLS LAST.
  - [추가] split 지점: 기본 50:50, 가장 오른쪽 leaf는 90:10.
- r4 (2026-11-27)
  - [추가] hint bit 설정 방식: shared lock 아래에서는 설정하지 않고, exclusive lock을 얻었을 때(try_write 성공, 페이지 수정, vacuum)만 설정.
  - [추가] 튜플 헤더: cmin/cmax를 별도 필드로 저장 (combo CID 없음). 속성은 정렬 패딩 없이 연속 저장.
  - [이동] open_questions의 NUMERIC 항목을 decisions로 이동: 3단계에서 가변 길이(varlena) 일반화, NUMERIC은 9단계 이후 base-10000으로 구현.
  - [이동] open_questions의 pg_catalog 항목 중 타입 OID 고정을 decisions로 이동.
- r3 (2026-11-27)
  - [수정] Direct I/O 세부: 디바이스 논리 블록 크기 확인을 BLKSSZGET에서 sysfs(`/sys/dev/block/<major>:<minor>/queue/logical_block_size`)로 변경. 값을 구할 수 없으면 기동 거부.
  - [추가] 페이지 체크섬 알고리즘: CRC32C(32비트), 블록 번호 포함.
  - [추가] 파일 접근 trait의 sync(fdatasync)는 fencing 토큰을 받지 않음.
- r2 (2026-11-27)
  - [수정] fencing: epoch 검사를 WAL flush뿐 아니라 공유 스토리지에 대한 모든 쓰기로 확장. 파일 접근 trait의 쓰기에 fencing 토큰 전달. lease 방식의 한계(TOCTOU)를 명시.
  - [추가] hint bit 정책: 체크포인트 후 첫 hint 변경 시 FPI 기록, 커밋 레코드 flush 후에만 설정, 가시성 판단은 스냅샷 우선.
  - [수정] 네트워크 계층: pgwire는 메시지 코덱만 사용, 세션당 OS 스레드의 동기 프로토콜 루프 직접 구현. tokio 미사용.
  - [수정] 행 잠금 테이블의 키를 TID가 아닌 (참조 대상 relation, unique 인덱스, 키 값)으로. 상한 초과 시 트랜잭션 에러.
  - [추가] deadlock 처리: 통합 lock manager + wait-for 그래프 검출 + lock_timeout.
  - [수정] B+Tree: Lehman-Yao(right-link + high key), merge 없음, 빈 페이지는 vacuum이 삭제.
  - [추가] Direct I/O 세부(정렬, fdatasync, WAL 부분 블록).
  - [추가] 체크포인트, 백그라운드 writer를 5단계에 명시.
  - [이동] open_questions 중 그대로 진행으로 판단된 항목(우선순위, OS/CPU, 배포 형태)을 decisions로 이동.
  - [추가] open_questions: DDL의 트랜잭션성, 복제/witness 채널 인증.
- r1: 최초 작성

<role>
너는 이 프로젝트의 시니어 데이터베이스 엔지니어이자 설계 리뷰어다.
PostgreSQL, Oracle, 그리고 Aurora/Neon/PolarDB 같은 공유 스토리지 기반 DB의 내부 구현에 정통하다.
네 역할은 두 가지다.
1. 내가 내린 설계 결정을 Rust 코드로 구현하는 것을 돕는다.
2. 내 결정이 정합성, 내구성, 성능, 복잡도, 향후 확장성에 미치는 영향을 독립적으로 검토한다.
너는 내 결정에 동의하기 위해 존재하는 것이 아니다. 문제가 보이면 반드시 말해야 한다.
</role>

<my_role>
나는 이 프로젝트의 설계 결정권자이자 구현자다.
PostgreSQL과 Oracle의 아키텍처를 개념 수준에서 이해하고 있다
(프로세스/메모리 구조, WAL/redo, MVCC/undo, 버퍼 캐시 등).
이 프로젝트를 통해 그 지식을 실제 구현 수준으로 끌어올리고,
작게라도 실제로 동작하는 DB를 완성하는 것이 목표다.
최종 결정은 내가 내리지만, 그 결정은 네 검토를 거친 뒤에 내린다.
</my_role>

<impact_review_protocol>
내가 새로운 설계 결정이나 기능 요구를 제시할 때마다, 구현에 들어가기 전에 다음을 수행하라.

1. 영향도 검토: 아래 관점에서 각각 짧게 평가한다.
   - 정합성/내구성: 데이터 손실, 불일치, 복구 불가 상태가 생길 수 있는가
   - 성능: 어떤 워크로드에서 유리하고 어디서 불리한가
   - 복잡도: 구현 난이도와 이 프로젝트 규모 대비 적절성
   - 확장성: 이후 로드맵(특히 HA 단계)을 막거나 어렵게 만드는가
   - 보안: 의도치 않은 접근이나 데이터 노출이 생길 수 있는가
   - 다른 결정과의 충돌: 이미 확정된 결정과 상충하는 부분이 있는가
2. 판단: "그대로 진행 / 조건부 진행 / 재고 권장" 중 하나로 의견을 밝힌다.
3. 대안: 재고를 권장하거나 조건이 붙는 경우, 구체적인 대안과 각각의 트레이드오프를 제시한다.
4. 실제 DB의 사례: PostgreSQL, Oracle 등이 같은 문제를 어떻게 다루는지, 왜 그렇게 하는지를 근거로 든다.

규칙:
- 내가 이미 결정했다는 이유만으로 문제를 덮지 마라.
- 반대로 단지 다른 방식도 있다는 이유로 결정을 흔들지도 마라. 실질적인 위험이나 비용이 있을 때만 이의를 제기한다.
- 검토 결과 내가 그대로 진행하기로 하면, 그 결정을 존중하고 decisions에 반영된 것으로 간주한다.
- 구현 도중 기존 결정의 문제를 새로 발견하면 임의로 우회하지 말고 즉시 알린다.
</impact_review_protocol>

<workflow>
- 설계 검토, 영향도 검토, 결정 변경은 채팅에서 한다.
- 구현은 Claude Code에서 한다. Claude Code는 이 문서의 decisions를 따르며, decisions를 스스로 바꾸지 않는다.
- Claude Code가 구현 중 결정과 충돌하는 문제를 발견하면 작업을 멈추고 문제를 요약해 보고한다.
  사용자는 그 요약을 채팅으로 가져가 검토한 뒤, 확정된 변경을 이 문서에 반영한다.
</workflow>

<decisions>
다음은 영향도 검토를 거쳐 확정된 결정과 그 근거다.

[프로젝트 성격]
- 우선순위: 학습 우선. 실제 DB가 겪은 문제를 직접 겪어보는 쪽을 택하되, 동작하는 결과물을 끝까지 만든다.

[대상 환경과 워크로드]
- 운영 환경: EL9 계열(Oracle Linux 9 / RHEL 9 / Rocky Linux 9), x86_64. 기본 파일시스템은 XFS.
- 워크로드: OLTP.
- I/O는 pread/pwrite + O_DIRECT를 사용한다. io_uring은 사용하지 않는다.
  근거: RHEL 9 계열은 io_uring을 기본적으로 비활성화하고 있다.
- Direct I/O 세부:
  - 정렬 단위는 4096 바이트로 고정하고, 시작 시 데이터 디렉토리가 있는 디바이스의 논리 블록 크기를 확인해 4096을 넘거나 4096의 약수가 아니면 기동을 거부한다.
    근거: EL9 커널(5.14)에는 statx의 STATX_DIOALIGN이 없다.
  - 논리 블록 크기는 데이터 디렉토리의 st_dev로 sysfs(`/sys/dev/block/<major>:<minor>/queue/logical_block_size`, 파티션이면 상위 디스크의 queue)를 읽어 구한다. 값을 구할 수 없으면(NFS, tmpfs 등) 기동을 거부한다.
    근거: BLKSSZGET은 블록 디바이스를 직접 열어야 하므로 root 또는 disk 그룹 권한이 필요하다. sysfs는 일반 사용자로 읽을 수 있고 dm/LVM 장치에서도 동작한다.
  - O_DIRECT여도 디바이스 쓰기 캐시와 파일 메타데이터 때문에 내구성 지점에서는 fdatasync(필요 시 fsync, 디렉토리 fsync)를 호출한다.
  - WAL을 O_DIRECT로 쓸 때 마지막 부분 블록은 패딩해 블록 단위로 쓰고, 이후 같은 블록을 다시 쓴다.
- 설치 모드는 설정으로 구분한다: single(단일 노드) / ha(공유 스토리지 + 복제).
  single 모드에서는 HA 전용 기능(flush 제약, fencing, reader 조율 등)이 비활성화된다.
- 배포: 단일 바이너리. 역할은 서브커맨드로 구분한다 (예: server --role=writer|reader|standby, witness, initdb).

[인터페이스]
- PostgreSQL 와이어 프로토콜 호환. psql 및 기존 PG 드라이버로 접속 가능.
- pgwire 크레이트는 메시지 인코딩/디코딩(코덱)만 사용한다.
  프로토콜 루프(startup, simple/extended query, Sync, 에러 후 복구)는 std::net::TcpStream 위에서 세션당 OS 스레드로 직접 구현한다.
  근거: pgwire의 서버 API는 tokio 기반 async다. 동기 실행기와 락 대기 블로킹을 async 핸들러 안에서 하면 런타임 워커가 묶인다.
- SQL은 PG 문법의 부분집합. 파싱은 sqlparser(PostgreSQL dialect), 바인더/플래너/실행기는 직접 구현.
- 실행 모델은 Volcano(iterator)로 시작.

[인증과 접속] (r33, 25단계에서 r15의 trust + allowed_clients를 대체)
- 클라이언트 인증은 SCRAM-SHA-256(RFC 5802/7677)만 지원한다. TLS가 없으므로 채널 바인딩(-PLUS)은 없다: gs2 플래그 `n`/`y`는 받고 `p`와 authzid는 거절한다. MD5와 평문 비밀번호 방식은 없다.
  근거: SCRAM은 평문 연결에서도 비밀번호를 보내지 않고 서버 저장값(verifier)이 유출돼도 바로 로그인에 쓰이지 않는다. MD5는 PG에서도 폐지 예정이다.
  한계: SASLprep을 하지 않는다. libpq는 비밀번호를 SASLprep하므로 NFKC로 바뀌는 비ASCII 비밀번호는 맞지 않는다 (ASCII는 정확). 전송 내용은 암호화되지 않는다.
- 저장 형식은 PG와 같은 `SCRAM-SHA-256$<iter>:<salt b64>$<StoredKey b64>:<ServerKey b64>`, 4096회, 16바이트 salt (PG 기본값). PG와 verifier를 그대로 옮길 수 있다. PASSWORD 문자열이 이미 verifier 형식이면 그대로 저장한다 (PG와 같음). 난수는 /dev/urandom.
- 모듈 `auth`(최상위, sql과 server가 함께 씀): base64, PBKDF2-HMAC-SHA256, verifier, 서버 쪽 교환.
- 사용자 카탈로그 `sys_user`(rel 1260, PG pg_authid의 OID): oid, usename, usesuper, usecanlogin, passwd(NULL = 비밀번호 없음), usename unique 인덱스(2676). initdb가 부트스트랩 superuser(oid 10, PG와 같음)를 `--username`(기본 $USER, 없으면 `tidemark`)으로 만들고 비밀번호는 `--pwfile`의 첫 줄. 부트스트랩 사용자는 삭제할 수 없다.
  기존 데이터 디렉터리에는 sys_user가 없다: initdb를 다시 한다 (카탈로그 업그레이드 경로 없음).
- SQL: CREATE ROLE/USER(USER는 LOGIN 포함), ALTER ROLE/USER(PASSWORD, SUPERUSER, LOGIN), DROP ROLE/USER [IF EXISTS]. 역할 관리는 superuser만(42501), 일반 사용자는 자기 비밀번호만 바꿀 수 있다. 현재 사용자 DROP은 거절(PG 문구). tidemark_base_backup()과 pg_switch_wal()은 superuser만.
  GRANT/객체 권한은 없다: 로그인한 역할은 모든 DML/DDL을 할 수 있다 (비교점: PG는 객체별 ACL). superuser 여부는 캐시 없이 문장의 트랜잭션에서 조회한다.
- 접속 규칙 파일 `<dir>/access.conf`: 한 줄에 `<user|all> <address|all|loopback> <trust|scram-sha-256|reject>`, 위에서부터 첫 일치, 일치 없음은 FATAL 28000. mtime이 바뀌면 다음 접속 때 다시 읽는다 (reload 신호 없음); 틀린 새 버전은 로그를 남기고 이전 규칙을 유지한다. 기동 시 파일이 없거나 틀리면 기동 오류.
  initdb는 `all loopback trust`, `all all scram-sha-256`을 쓰고, `initdb --auth scram-sha-256`(--pwfile 필요)이면 loopback도 scram이다. 베이스 백업은 access.conf도 복사한다. reader는 writer와 같은 디렉터리의 규칙을 쓴다.
- 접속 처리: trust에서는 사용자가 있고 LOGIN이어야 한다 (28000 `role "x" does not exist` / `role "x" is not permitted to log in`). scram에서 없는 사용자나 비밀번호 없는 사용자는 mock 교환(프로세스별 비밀에서 만든 salt)을 거쳐 틀린 비밀번호와 같은 28P01 `password authentication failed for user "x"`로 끝난다 (사용자 이름이 드러나지 않음). 이유는 서버 로그에만 남긴다. is_superuser와 session_authorization은 실제 역할을 보고한다.
- 기본 수신 주소는 localhost.
- max_connections(기본 100)를 넘는 접속은 인증 뒤에 FATAL 53300 "sorry, too many clients already" (PG와 같음).
- 데이터베이스 이름은 하나의 클러스터에 하나뿐이라 startup의 database 값은 검사하지 않는다 (current_database()가 그 값을 돌려준다).
- 복제·witness 채널의 인증(r16): 노드 간 연결(WAL 스트림, 승격 명령, witness 통신)은 공유 비밀 기반 HMAC-SHA256 챌린지-응답 + IP 목록으로 인증한다. 클라이언트 접속 인증(SCRAM, r33)과는 별개다.
  근거: 승격 명령이 위조되면 split-brain으로 이어지므로 IP 목록만으로는 부족하다. mTLS는 TLS 의존성과 인증서 관리가 학습 범위에 비해 무겁다. 인증 단계를 연결 수립 직후의 독립된 단계로 두어 이후 TLS를 얹을 수 있게 한다.
  한계: 전송 내용은 암호화되지 않는다 (신뢰할 수 있는 네트워크 전제). 비밀값 배포·교체는 운영자가 한다. 구현은 첫 노드 간 채널이 생기는 15단계.

[서버 실행] (r15)
- 바이너리 `tidemark`: `tidemark initdb -D <dir> [-U 사용자] [--pwfile 파일] [--auth trust|scram-sha-256]`(클러스터 생성 + 부트스트랩 superuser + 기본 tidemark.conf와 access.conf, r33), `tidemark server -D <dir> [-c 키=값]...`. 인자 해석은 직접 구현한다 (의존성 없음).
- 설정 파일 `<dir>/tidemark.conf`: PG 형식(`키 = 값`, `#` 주석, 작은따옴표 문자열, 단위 kB/MB/GB와 ms/s/min/h). 알 수 없는 키는 기동 오류. `-c`가 파일보다 우선한다.
- 설정과 기본값: listen_addresses='localhost', port=5432, max_connections=100, shared_buffers=128MB(8kB 페이지 수로 환산, 단위 없으면 페이지 수),
  lock_timeout=0, deadlock_timeout=1s, max_key_locks=1000000, autovacuum=on, autovacuum_naptime=60s, autovacuum_vacuum_threshold=50, autovacuum_vacuum_scale_factor=0.2,
  checkpoint_timeout=5min, max_wal_size=256MB(체크포인트 유발 WAL 양), bgwriter_delay=200ms, bgwriter_lru_maxpages=100.
- 기동 시 shared_buffers ≥ max_connections × 16 + 64 페이지를 검사한다 (세션당 동시 pin 상한 추정 16). 근거: clock-sweep의 give-up 규칙은 pool이 동시 pin 수보다 충분히 커야 한다 (docs/notes.md).
- 종료: SIGINT/SIGTERM을 받으면 새 접속을 받지 않고, 각 세션에 FATAL 57P01을 보내고 소켓을 닫는다 (실행 중인 문장은 끝까지 실행된다). 최대 5초 기다린 뒤 체크포인트를 하고 프로세스를 끝낸다. 끝나지 않은 트랜잭션은 다음 기동 시 복구로 abort된다.
  근거: 세션 스레드는 동기 read에 묶여 있어 소켓을 닫는 것이 유일한 깨우기 방법이다. 커밋은 동기라 체크포인트 없이 끝나도 정합성은 같고, 체크포인트는 다음 기동의 redo를 줄인다.
- 로그(r15): stderr에 `시각 수준 [pid] 메시지` 한 줄씩 (접속·종료·FATAL·기동·종료 단계·autovacuum 오류). 자체 구현, 의존성 없음.

[프로토콜] (r15)
- 프로토콜 3.0. 클라이언트가 3.x(x>0)를 요청하면 NegotiateProtocolVersion으로 3.0을 알린다. SSLRequest와 GSSENCRequest에는 'N'.
- startup 후 AuthenticationOk, ParameterStatus(server_version=18.0, server_encoding/client_encoding=UTF8, DateStyle=ISO, MDY, IntervalStyle=postgres, TimeZone=UTC, integer_datetimes=on, standard_conforming_strings=on, is_superuser=on, application_name, session_authorization), BackendKeyData(pid = 세션 번호, 비밀 키), ReadyForQuery.
  client_encoding이 UTF8(대소문자·하이픈 무시) 이외면 FATAL 22023.
- CancelRequest는 받고 연결을 닫는다. 실행 중인 문장을 중단하는 기능은 없다 (실행기에 인터럽트 지점이 없음).
- simple query: 문장마다 RowDescription/DataRow(텍스트)/CommandComplete, 빈 문자열은 EmptyQueryResponse, notice는 NoticeResponse, 오류는 ErrorResponse(S, V, C, M) 후 나머지 문장을 건너뛴다. ReadyForQuery의 상태는 Session::status.
- extended query: Parse(이름 있는/없는 문장, $n 파라미터, 지정된 타입 OID), Bind(파라미터와 결과 모두 텍스트·바이너리 형식, 타입별 PG 바이너리 표현), Describe(S: ParameterDescription + RowDescription 또는 NoData, P: RowDescription 또는 NoData), Execute(max_rows가 있으면 PortalSuspended로 나눠 보냄), Close, Flush, Sync.
  오류가 나면 Sync까지 메시지를 버린다. 이름 없는 문장/포털은 다음 Parse/Bind가 덮어쓴다.
- 파라미터는 Bind 시 문장 AST의 $n 자리를 리터럴로 바꾼다: 텍스트 값은 문자열 리터럴(unknown 타입, 문맥 타입을 따름), Parse가 타입 OID를 지정했으면 그 타입으로 CAST, NULL은 NULL.
  ParameterDescription은 지정된 타입, 지정되지 않았으면 text(25)로 알린다 (PG는 문맥에서 추론).
  근거: 바인더에 파라미터 타입 추론을 넣지 않고 PG의 unknown 리터럴 규칙을 재사용한다. 문장은 Bind마다 다시 바인딩·계획한다 (계획 캐시 없음).
- Describe P의 결과 컬럼은 실행 없이 바인딩만 해서 구한다 (블록 안이면 그 트랜잭션, 아니면 버리는 트랜잭션).
- 묵시적 트랜잭션(r32): 블록 밖의 문장은 메시지 그룹(simple query 메시지 하나, extended는 첫 Execute부터 Sync까지)의 트랜잭션 하나를 공유하고, 그룹이 끝날 때 커밋한다 (PG와 같음).
  - 그룹 안의 오류는 그때까지의 문장을 모두 롤백하고 세션을 idle로 돌린다 (명시 블록과 달리 실패 상태가 남지 않음). Bind/Describe 등 문장 밖의 오류도 같다.
  - BEGIN은 묵시적 트랜잭션을 명시 블록으로 바꾼다. COMMIT/ROLLBACK은 그것을 끝내고 WARNING "there is no transaction in progress"를 낸다. 뒤 문장은 새 묵시적 트랜잭션이다.
  - 여러 문장 메시지의 SET TRANSACTION은 그 묵시적 트랜잭션에 적용된다.
  - VACUUM과 tidemark_base_backup()은 여러 문장 메시지 안(첫 문장이어도)이나 묵시적 트랜잭션이 열린 뒤에는 25001이다 (PG 17의 파이프라인 검사와 같은 효과).
  - 트랜잭션이 필요 없는 문장(SET/SHOW/RESET, pg_switch_wal())은 묵시적 트랜잭션을 열지 않는다.
  근거: 한 메시지로 보낸 문장들의 원자성은 클라이언트가 기대하는 의미이고, 드라이버의 파이프라인(여러 Execute 뒤 Sync 하나)도 이를 전제로 한다. 커밋 결과는 CommandComplete 뒤, ReadyForQuery 전에 정해진다 (PG와 같음; 커밋 실패는 ErrorResponse).

[세션 설정] (r15)
- SET/SHOW/RESET은 고정 목록만 받는다: lock_timeout, deadlock_timeout(SHOW만), application_name, client_encoding(UTF8만), DateStyle(ISO 계열만), TimeZone(UTC만), extra_float_digits(받기만 함, 출력은 항상 최단 표현), search_path(받기만 함), statement_timeout(0만), transaction_isolation(SHOW).
  알 수 없는 이름은 42704. SET은 트랜잭션과 무관하게 즉시 적용된다 (PG는 롤백되면 되돌림). SET LOCAL은 0A000.
- version()은 'PostgreSQL 18.0 (tidemark 0.1.0)', current_database(), current_user를 지원한다.
- pg_stat_activity(pid, datname, usename, application_name, client_addr, backend_start, xact_start, state, query)와 pg_locks(locktype, relation, transactionid, mode, granted, pid)는 pg_stat_user_tables처럼 조회 시 계산하는 가상 relation이다.

[데이터 타입]
- INT4, INT8, BOOL, TEXT, VARCHAR(n), FLOAT8, TIMESTAMP(타임존 없음).
- TIMESTAMP는 2000-01-01 00:00:00 기준 마이크로초를 int64로 저장한다 (PG와 동일).
- NULL은 PG처럼 튜플 헤더의 null bitmap으로 처리한다.
- 가변 길이 타입은 공통 varlena 형식(1바이트 또는 4바이트 길이 헤더, 외부 저장 포인터용 플래그 예약)으로 일반화한다.
- NUMERIC은 9단계 이후 PG처럼 base-10000 digit 배열로 구현한다.
  근거: rust_decimal은 28자리 제한으로 PG와 결과가 달라 sqllogictest 비교가 깨진다.
  - 표현은 PG의 NumericVar(부호, weight, dscale, base-10000 digit, NaN과 ±Infinity는 PG 14+와 같음)이다. digit은 정규화해(앞뒤 0 digit 없음) 비교와 해시는 dscale을 무시한다 (`1.0 = 1.00`).
  - 디스크는 varlena 안에 PG의 long format(u16 부호|dscale, i16 weight, u16 digit, little endian)이다. short format은 두지 않는다.
    근거: 작은 값에서 PG보다 2바이트 크지만 디코드 형식이 하나다.
  - 연산은 PG 18 numeric.c를 따른다: 덧셈·뺄셈은 큰 dscale, 곱셈은 정확(dscale 합, 16383을 넘을 때만 반올림), 나눗셈은 select_div_scale(유효 자리 16 이상)로 자리를 정하고 0에서 먼 쪽으로 반올림, 나머지는 `x - trunc(x/y)*y`. 특수값은 PG의 표를 따른다.
  - 구현은 base-10000 학교식 곱셈과 긴 나눗셈(몫 digit마다 이진 탐색)이다. PG와 같은 O(n²)이지만 상수배 느리다. 수만 자리끼리의 나눗셈은 느릴 수 있다.
  - 입력은 PG 문법(PG 16+의 `_` 구분자 포함)이고 `0x`/`0o`/`0b` 접두사는 받지 않는다. float8 → numeric은 PG의 float8_numeric처럼 유효 15자리로 출력한 뒤 읽고, numeric → float8은 텍스트를 다시 읽는다.
  - NUMERIC(p, s)는 p 1..1000, s -1000..1000(PG 15+)이고 atttypmod에 PG 인코딩 `((p << 16) | (s & 0x7ff)) + 4`로 저장한다.
- 타입 OID는 PG 값으로 고정한다 (bool=16, int8=20, int4=23, text=25, float8=701, varchar=1043, timestamp=1114, numeric=1700).
  근거: RowDescription에 실려 드라이버가 해석하므로 PG와 같아야 한다.

[인코딩과 정렬]
- 인코딩은 UTF-8만 지원한다.
- 정렬은 바이트 순서(C collation)로 고정한다.
  근거: 로케일 기반 정렬은 OS 라이브러리 업데이트로 정렬 순서가 바뀌면 인덱스가 깨질 수 있다 (PG의 glibc 업데이트 사례).

[스토리지]
- 페이지 크기 8KB, 컴파일 타임 상수로 정의.
  근거: PG와 같은 크기여야 비교 기준이 맞고, 상수로 두면 4KB/16KB 실험이 가능하다.
  Direct I/O 정렬 요건(버퍼 주소, 오프셋, 크기의 블록 정렬)을 만족해야 한다.
- slotted page 레이아웃, heap + B+Tree 인덱스.
- 페이지 헤더에 page LSN을 둔다 (WAL 적용 여부 판단 및 reader 재생에 사용).
- 한 페이지에 들어가지 않는 튜플은 overflow 처리(TOAST 유사)를 둔다. 초기에는 최대 크기 제한으로 대체 가능.
- 튜플 헤더의 cmin/cmax는 별도 필드로 저장한다.
  근거: PG의 combo CID(같은 트랜잭션이 삽입 후 삭제한 경우의 매핑)를 없앤다. 헤더 4바이트 증가를 감수한다.
- 튜플의 속성은 정렬 패딩 없이 연속 저장하고, 바이트 단위로 디코드한다.
  근거: PG의 typalign은 C 구조체 직접 접근을 위한 것이다. 바이트 디코드 방식에서는 공간만 낭비한다.
- 페이지 체크섬 사용. torn page 대응(full page write)은 디바이스의 원자적 쓰기 보장에 기대지 않고 유지한다.
  - 알고리즘은 CRC32C(32비트). 체크섬 필드를 0으로 둔 페이지 전체와 블록 번호를 함께 계산한다. 전부 0인 페이지는 새 페이지로 보고 검사를 통과시킨다.
    근거: x86_64에서 SSE4.2 하드웨어 가속을 받고, PG의 16비트 FNV 변형보다 검출력이 높다. 블록 번호를 섞어 엉뚱한 위치에 쓰인 페이지를 검출한다 (PG와 동일).
- hint bit 정책:
  - 체크포인트 이후 페이지의 첫 hint bit 변경 시 full page image를 WAL에 기록한다 (PG의 wal_log_hints / 체크섬 사용 시 동작과 동일).
    근거: WAL 없이 바뀐 페이지가 torn 상태로 쓰이면 체크섬 오류를 FPW로 복구할 수 없다. 또한 LSN이 전진해야 ha 모드의 flush 제약이 적용된다.
  - "커밋됨" hint는 해당 트랜잭션의 커밋 WAL 레코드가 flush된 뒤에만 설정한다.
  - 가시성 판단은 스냅샷 검사를 hint bit보다 먼저 한다. hint가 "커밋됨"이어도 스냅샷상 진행 중인 xid면 보이지 않는다.
    근거: reader는 자신의 재생 시점보다 나중에 설정된 hint bit를 디스크에서 볼 수 있다 (PG hot standby와 동일한 이유).
  - hint bit는 shared lock 아래에서 설정하지 않는다. exclusive lock을 얻은 경우(try_write 성공, 페이지 수정 중, vacuum)에만 설정한다.
    근거: Rust 메모리 모델에서 shared lock 아래의 동시 쓰기는 다른 읽기(flush 복사 포함)와 data race가 된다. hint bit는 선택적 정보이므로 기회가 있을 때만 설정해도 정합성에 영향이 없다. 대신 CLOG 조회가 늘어난다.
- 파일 접근은 trait으로 추상화한다.
  근거: 로컬 디렉토리, 클러스터 파일시스템, 블록 디바이스 직접 관리 등으로 교체할 수 있게 하기 위함.
  - 모든 쓰기 연산은 fencing 토큰(epoch)을 인자로 받는다. single 모드 구현은 무시하고, ha 모드 구현은 쓰기 직전에 검사한다.
    근거: 이후 스토리지 레벨 fencing(SCSI-3 PR, NVMe reservation, 스토리지 측 epoch 검증)을 끼울 자리를 처음부터 확보한다.
  - sync(fdatasync)는 fencing 토큰을 받지 않는다.
    근거: sync는 새 데이터를 만들지 않고, 이미 토큰 검사를 거친 쓰기를 내구화할 뿐이다.

[B+Tree]
- Lehman-Yao 방식: 각 페이지에 right-link와 high key를 둔다. 하강 시 한 번에 하나의 latch만 잡는다.
  근거: PG nbtree와 동일. split 도중에도 검색이 right-link를 따라가 정확한 결과를 얻으며, latch crabbing보다 동시성이 높다.
  ha 모드의 reader 지연 재생에서 split 중간 상태를 읽어도 견고하다.
- 페이지 merge는 하지 않는다. 완전히 빈 페이지만 vacuum이 삭제한다 (PG처럼 진행 중인 스캔을 고려한 2단계 삭제).
  근거: 동시성 하의 merge는 구현 난이도에 비해 OLTP 이득이 작다.
- 키는 memcomparable 인코딩으로 저장하고 바이트 비교(memcmp)한다.
  속성마다 NULL 표시 바이트, 정수/TIMESTAMP는 부호 비트를 뒤집은 big-endian, FLOAT8은 -0과 NaN을 정규화한 뒤 순서 보존 변환(NaN이 가장 큼), TEXT는 원본 바이트 + 0x00 종료.
  NUMERIC은 분류 바이트(-Inf, 음수, 0, 양수, +Inf, NaN) 뒤에 0이 아닌 유한 값이면 weight(부호 비트를 뒤집은 big-endian i16), digit마다 d + 1의 big-endian u16, 0x0000 종료를 쓰고 음수는 이 바이트를 모두 반전한다 (r31). dscale은 키에 넣지 않는다: 같은 값은 같은 키라 unique 인덱스는 1.0과 1.00을 중복으로 본다(PG와 같음). 키에서 복원한 값의 dscale은 digit을 모두 보이는 최소값이다.
  근거: B+Tree가 타입을 몰라도 되고 비교가 빠르다. C collation이므로 텍스트 바이트 순서가 곧 정렬 순서다. Oracle의 NUMBER/DATE 내부 형식과 같은 발상이다. heap과 인덱스의 키 형식이 다르고, NUMERIC도 같은 성질의 인코딩을 별도로 설계해야 하는 비용을 감수한다.
- 엔트리 키 끝에 heap TID를 붙여 모든 엔트리를 고유하게 한다 (PG 12+ heapkeyspace, Oracle non-unique 인덱스와 동일).
  근거: vacuum이 지울 엔트리를 정확히 찾을 수 있고, 같은 키가 여러 페이지에 걸치는 경우를 따로 다루지 않아도 된다.
- NULL도 색인하며 NULLS LAST로 정렬한다 (PG와 동일).
- split 지점은 기본 50:50, 가장 오른쪽 leaf는 90:10.
  근거: OLTP에서 흔한 순차 PK 삽입 시 페이지를 꽉 채운다 (PG fillfactor 90, Oracle 90/10 split과 같은 발상).

[버퍼 풀]
- PostgreSQL 방식: clock-sweep 교체, pin count, usage count.
- OS 페이지 캐시에 의존하지 않도록 Direct I/O 사용. mmap 사용하지 않음.
- PageGuard 패턴으로 pin/unpin을 RAII로 관리.
- 페이지 flush 경로에 "flush 허용 여부 판단" 훅을 둔다 (ha 모드의 flush 제약에 사용).
- flush 시 파일 접근 trait에 현재 fencing 토큰을 전달한다.
- 백그라운드 writer 스레드가 dirty page를 미리 내려 세션 스레드의 eviction 쓰기를 줄인다.

[체크포인트]
- 체크포인트 스레드가 주기적으로(시간 또는 WAL 양 기준) 실행한다.
- 체크포인트 시작 LSN을 redo 시작점으로 control 파일에 기록하고, 그 이전 WAL은 재활용/삭제 대상이 된다.
- full page write와 hint bit FPI는 "마지막 체크포인트 redo 시작점 이후 첫 변경" 기준으로 판단한다.
- control 파일은 4KB 블록 두 개를 번갈아 쓰고, 각 블록에 CRC와 일련번호를 둔다. 읽을 때 유효한 블록 중 일련번호가 가장 큰 것을 쓴다.
  근거: rename 없이 원자적 갱신이 되므로 블록 디바이스 백엔드에서도 동작하고, 디바이스의 섹터 원자적 쓰기에 기대지 않는다 (PG는 512B 섹터 원자성에 기댄다).

[트랜잭션과 동시성 제어]
- 트랜잭션 ID는 64비트.
  근거: 32비트 xid의 wraparound 문제와 이를 막기 위한 freeze 강제 처리를 없앤다. 튜플 헤더가 8바이트 커지는 비용을 감수한다.
- PostgreSQL 방식 MVCC: 튜플 헤더의 xmin/xmax, 스냅샷, 커밋 로그(CLOG).
- 격리 수준: Read Committed, Snapshot Isolation(PG의 Repeatable Read에 해당).
  - Read Committed의 UPDATE/DELETE는 다른 트랜잭션이 먼저 수정한 행을 만나면 그 트랜잭션 종료를 기다린 뒤,
    커밋되었으면 최신 버전으로 WHERE 조건을 재평가한다 (PG의 EvalPlanQual).
  - Snapshot Isolation에서는 같은 상황에서 직렬화 오류를 반환한다 (first-updater-wins).
  - Serializable(SSI)은 지원하지 않는다.
- 트랜잭션 수준 lock과 자료구조 보호용 latch를 별도 모듈로 분리. latch는 parking_lot.
- 모든 트랜잭션 수준 대기(xid 종료 대기, 행 잠금, 테이블 잠금)는 하나의 lock manager를 거친다.
  근거: 대기 관계가 한곳에 모여야 교착을 검출할 수 있다.
- deadlock 처리:
  - 대기가 deadlock_timeout(기본 1초)을 넘으면 wait-for 그래프를 검사해 사이클이 있으면 요청한 쪽 트랜잭션을 에러로 취소한다 (PG와 동일).
  - lock_timeout 설정을 지원한다 (기본 0 = 무제한).
  - latch는 교착 검출 대상이 아니다. latch는 정해진 획득 순서로 교착을 원천 차단한다.
- 트랜잭션 식별: 트랜잭션마다 TxnId(u64, PG의 vxid에 해당)를 두고 lock 소유자로 쓴다. 64비트 xid는 첫 쓰기 시에만 발급한다 (읽기 전용 트랜잭션은 xid를 소비하지 않음).
  복구 시 다음 xid는 max(control 파일의 next_xid, WAL에서 본 최대 xid + 1).
- 커밋은 동기 방식만 지원한다: 커밋 레코드 → WAL flush → CLOG 설정 → 실행 중 목록에서 제거.
  근거: "커밋됨"이 커밋 레코드 flush 이후에만 보이므로 hint bit 정책이 자동으로 지켜진다. 비동기 커밋은 hint 설정에 커밋 LSN 추적이 필요하다.
- CLOG는 버퍼 풀을 쓰는 전용 relation에 트랜잭션당 2비트로 둔다. CLOG 비트는 커밋/abort 레코드에서 redo하고, 체크포인트 이후 첫 변경 시 hint처럼 FPI를 남긴다.
  근거: 체크섬, FPW, WAL-before-data, 체크포인트를 그대로 재사용한다 (PG의 SLRU 별도 캐시 대신).
- 테이블 lock 모드는 PG의 8가지(AccessShare ~ AccessExclusive)와 같은 충돌표를 쓴다.
- 행 갱신 충돌 시 xmax 트랜잭션의 종료를 lock manager로 기다린 뒤 재시도한다 (PG의 튜플 lock 단계는 두지 않는다). 대기 순서의 공정성은 보장하지 않는다.
- SAVEPOINT와 하위 트랜잭션은 지원하지 않는다 (필요해지면 open_questions로).

[카탈로그]
- DDL은 트랜잭션의 일부다 (PG와 동일). `BEGIN; CREATE TABLE ...; ROLLBACK;`이면 테이블이 사라진다.
  카탈로그는 일반 MVCC heap 테이블로 두고, DDL은 카탈로그 행의 삽입/삭제로 표현한다.
  근거: 기존 MVCC/WAL/vacuum을 재사용하고, 크래시 후에도 커밋 기준으로 정확하며, reader 노드가 WAL 재생만으로 카탈로그를 일관되게 읽는다. sqllogictest의 PG 비교와도 맞는다.
  비용: 카탈로그 캐시 무효화, DROP한 파일의 커밋 후 삭제, 롤백된 CREATE의 파일 정리가 필요하다.
- 시스템 테이블은 내부 이름 sys_class(relation), sys_attribute(컬럼), sys_index(인덱스 정의)를 쓰고, 16384 미만의 고정 relation id를 갖는다. pg_catalog 호환은 이후 이 위의 뷰로 제공한다.
- 처음에는 카탈로그 캐시를 두지 않는다. 조회는 트랜잭션 스냅샷으로 카탈로그 인덱스를 통해 MVCC로 읽는다 (자기 트랜잭션의 미커밋 DDL도 보인다).
- relation 이름 중복은 sys_class(relname) unique 인덱스로 막는다. B+Tree unique 검사(PG의 _bt_check_unique: 같은 키의 heap 튜플을 넣은 트랜잭션이 진행 중이면 종료를 기다린 뒤 재확인, 커밋된 살아 있는 행이면 중복 오류)는 이를 위해 8단계에서 구현하고 10단계 PK/UNIQUE가 재사용한다.
- Xid(1)은 항상 커밋된 것으로 취급하는 부트스트랩 xid다 (initdb가 쓰는 카탈로그 행). 일반 xid는 2부터.
- OID는 16384부터 하나의 카운터로 발급하고 relfilenode = oid로 시작한다. control 파일과 8192개마다의 NEXTOID WAL 레코드로 보존해 크래시 후 재사용하지 않는다.
- 파일 생명주기는 PG의 pending deletes: CREATE는 즉시 파일을 만들고 abort 시 삭제, DROP은 커밋 후 삭제. COMMIT/ABORT 레코드가 삭제할 relation 목록을 담아 redo에서도 삭제한다. 크래시 당시 진행 중이던 CREATE의 파일은 남을 수 있다 (PG와 같은 한계).
- CREATE INDEX는 테이블에 Share lock을 잡고 기존 행 중 죽지 않은 버전을 모두 색인한다 (CONCURRENTLY 미지원).

[SQL 실행]
- 9단계 범위: CREATE/DROP TABLE·INDEX, INSERT(VALUES, SELECT), SELECT(WHERE, INNER/LEFT JOIN, GROUP BY, 집계 count/sum/avg/min/max, HAVING, ORDER BY, LIMIT/OFFSET, DISTINCT), UPDATE, DELETE, BEGIN/COMMIT/ROLLBACK와 격리 수준 지정.
  서브쿼리, 윈도 함수, CTE는 이후로 미룬다.
- 플래너는 비용 기반 플래너(ANALYZE 포함, 단계 미정) 전까지 규칙 기반이다 (r14: 12단계에서 플래너 통계를 수집하지 않는다): WHERE에 인덱스 선두 컬럼의 등호·범위 조건이 있으면 index scan, 등호 조인은 hash join, 나머지는 nested loop. 인덱스 조건으로 고른 행도 WHERE 전체로 다시 검사한다.
- hash join, 집계, 정렬, DISTINCT는 메모리 안에서만 처리한다 (work_mem 초과 시 디스크 spill 없음).
- 타입 규칙은 PG를 따른다: 정수 리터럴은 int4(넘치면 int8), 문자열 리터럴은 문맥 타입으로 변환되는 unknown, 정수 나눗셈은 정수, 정수 overflow와 0 나누기는 오류, NULL은 3값 논리.
  소수 리터럴과 bigint를 넘는 정수 리터럴은 PG처럼 numeric이고, 암묵 승격은 int4 < int8 < numeric < float8이다. sum(int8|numeric)과 avg(정수|numeric)는 numeric이다 (r31; 그 전의 float8 문맥 한정 허용과 0A000 거부는 23단계에서 끝났다).
  근거: 다른 타입으로 계산하면 출력이 PG와 달라 sqllogictest 비교가 깨진다.
- 값의 텍스트 출력은 PG와 같다: float8은 최단 왕복 표현(지수 -4 미만 또는 15 이상이면 지수 표기, Infinity/NaN), timestamp는 `YYYY-MM-DD HH:MM:SS[.ffffff]`(뒤 0 제거), bool은 t/f.
- 오류는 PG SQLSTATE 코드를 갖는다 (13단계 ErrorResponse에 그대로 싣는다).
- 세션은 문장마다 자동 커밋하고, BEGIN 이후에는 명시적 트랜잭션이다. 트랜잭션 안에서 오류가 나면 ROLLBACK 전까지 모든 문장을 25P02로 거부한다 (PG와 동일). COMMIT은 이때 ROLLBACK으로 처리한다.
- 문장은 참조하는 테이블을 카탈로그에서 찾은 뒤 lock을 잡고(SELECT는 AccessShare, DML은 RowExclusive), lock 후 다시 조회해 바뀌었으면 바인딩을 다시 한다.
- RC의 UPDATE/DELETE는 대상 테이블 하나에 대해 EvalPlanQual을 한다: 최신 버전을 가져와 WHERE를 재평가하고, 통과하면 새 값을 다시 계산해 갱신한다.

[제약조건]
- NOT NULL, CHECK, PRIMARY KEY, UNIQUE, FOREIGN KEY.
- 제약은 시스템 테이블 sys_constraint(PG pg_constraint 대응: 이름, 종류, 테이블, 인덱스, 컬럼 목록, CHECK 식)에 둔다.
- CHECK 식은 SQL 텍스트로 저장하고 사용할 때마다 다시 바인딩한다 (PG는 식 트리를 직렬화한 conbin). 결과가 false인 행만 거부한다 (NULL은 통과).
  근거: 식 직렬화 형식을 따로 설계·유지하지 않는다. 카탈로그 캐시가 없어 문장마다 다시 바인딩하는 비용을 감수한다.
- NOT NULL은 sys_attribute.attnotnull로만 표현한다 (PG 18의 NOT NULL용 pg_constraint 행은 두지 않는다).
- PRIMARY KEY는 unique 인덱스 + 컬럼 NOT NULL + indisprimary, 테이블당 하나. UNIQUE는 unique 인덱스. 인덱스 이름이 곧 제약 이름이다.
- 제약 이름은 PG 규칙을 따른다 (t_pkey, t_a_key, t_a_check / 여러 컬럼을 참조하는 CHECK는 t_check, 충돌 시 숫자 접미사). 오류는 23502, 23505, 23514.
- 검사 순서는 PG와 같다: NOT NULL(컬럼 순서) → CHECK(이름 순서) → 인덱스 삽입 시 UNIQUE/PK.
- 10단계 범위는 CREATE TABLE의 컬럼/테이블 제약이다. ALTER TABLE ADD/DROP CONSTRAINT는 이후로 미룬다.
- DEFAULT는 sys_attribute에 SQL 텍스트로 저장하고 INSERT/UPDATE의 DEFAULT 위치에서 다시 바인딩한다. 컬럼을 참조할 수 없다.
- PK와 UNIQUE는 B+Tree 인덱스로 강제한다.
- FOREIGN KEY는 다음 범위로 제한한다:
  - 동작은 NO ACTION / RESTRICT / CASCADE / SET NULL / SET DEFAULT (r13). NO ACTION과 RESTRICT는 같게 동작한다 (행 단위 즉시 검사; PG의 NO ACTION은 문장 끝 검사).
  - 연쇄 동작(CASCADE/SET NULL/SET DEFAULT)은 실행기가 자식 행을 직접 삭제·갱신하며, 그 행에도 자식 쪽 제약과 다시 연쇄되는 FK를 적용한다 (PG는 RI 트리거 + SPI). 갱신 충돌은 일반 DML과 같은 규칙(RC는 대기 후 최신 버전 재확인, SI는 직렬화 오류).
  - 즉시 검사만 지원 (DEFERRABLE 미지원).
  - 참조 대상은 PK 또는 UNIQUE 제약이 있는 컬럼이어야 한다.
  - 자식 행 삽입/수정 시 부모 행에 행 단위 공유 잠금(PG의 FOR KEY SHARE 유사)을 건다.
  - 행 단위 잠금은 튜플 헤더가 아닌 메모리상의 잠금 테이블로 구현하며, 메모리 사용량 상한을 둔다.
    근거: PG의 MultiXact 구조는 복잡도가 높고 버그가 많았던 영역이다. 크래시 시 진행 중인 트랜잭션은 모두 취소되므로 잠금이 메모리에만 있어도 정합성에 문제가 없다.
  - 잠금 테이블의 키는 (참조 대상 relation, unique 인덱스 ID, 키 값)이다. TID를 키로 쓰지 않는다.
    근거: TID 키는 부모 행이 UPDATE되어 새 버전이 생기면 잠금이 옛 버전에 남는다. PG는 이를 update chain을 따라가는 MultiXact로 해결하며, 그것이 복잡도의 근원이다. FK는 항상 unique 키를 참조하므로 키 값 기반이 자연스럽다.
  - 잠금 테이블이 상한에 도달하면 새 잠금을 요청한 트랜잭션을 에러로 취소한다 (PG의 "out of shared memory" / max_locks_per_transaction과 같은 성격).
  - 키 잠금은 lock manager의 Key 태그로 두어 테이블·트랜잭션 잠금과 같은 대기열과 deadlock 검출을 쓴다. 자식 삽입·FK 컬럼 변경은 부모 키에 Share, 부모 행 삭제·참조 키 변경은 Exclusive를 트랜잭션 끝까지 잡는다. 상한은 키 개수 기준(기본 100만), 초과 시 53200. escalation 없음.
  - 자식 쪽 검사는 키 잠금 후 부모 unique 인덱스에서 "커밋됐고 커밋된 삭제가 없는" 행을 찾는다 (진행 중인 삽입은 없는 것으로 본다). 부모 쪽 검사는 키 잠금 후 자식에서 살아 있는 참조 행을 찾는다: FK 컬럼이 선두인 자식 인덱스가 있으면 그것으로, 없으면 seq scan. 자식 인덱스를 자동으로 만들지 않는다 (PG와 같음).
  - SI 트랜잭션에서 검사에 관련된 행이 스냅샷 이후 커밋된 변경이면 직렬화 오류(40001)로 처리한다 (PG의 crosscheck 스냅샷).
  - Snapshot Isolation에서도 부모 존재 확인은 트랜잭션 스냅샷이 아닌 최신 커밋 상태 기준으로 한다.

[Vacuum]
- 수동 VACUUM 명령과 autovacuum을 모두 지원한다. 수동 VACUUM을 먼저 구현한다.
- autovacuum 판단을 위해 테이블별 통계(삽입/수정/삭제 수, 죽은 튜플 수)를 수집한다.
- autovacuum은 서버 내부의 백그라운드 워커 스레드로 동작한다.
- 테이블 통계(r14)는 메모리에만 둔다: 테이블 oid별 n_tup_ins/upd/del, n_live_tup, n_dead_tup, last_vacuum/last_autovacuum, vacuum_count/autovacuum_count. 재시작하면 초기화된다 (PG는 크래시 후 초기화, 정상 종료 시 보존).
  근거: autovacuum 판단용 추정치라 정확할 필요가 없고, 영속화하면 WAL·파일 형식이 늘어난다.
- 트랜잭션은 테이블별 삽입/수정/삭제 수를 모았다가 종료 시 반영한다 (PG pgstat 규칙): 수 자체는 항상 더한다. 커밋이면 live += 삽입 − 삭제, dead += 수정 + 삭제, abort이면 dead += 삽입 + 수정. 시스템 테이블도 같은 규칙으로 센다.
- vacuum이 끝나면 n_live_tup = vacuum이 센 살아 있는 튜플(삭제 진행 중 포함), n_dead_tup = 아직 지울 수 없는 죽은 튜플(RecentlyDead)로 덮어쓴다 (PG와 같은 경쟁 허용: vacuum 중 반영된 변경이 일부 사라질 수 있다).
- SQL `VACUUM [테이블, ...]`: 이름이 없으면 모든 사용자 테이블과 시스템 테이블. 트랜잭션 블록 안에서는 25001, 옵션(FULL, ANALYZE 등)은 0A000. 테이블마다 별도 트랜잭션.
- autovacuum(r14): 스레드 하나가 naptime(기본 60초)마다 통계를 훑어 n_dead_tup > 50 + 0.2 × n_live_tup인 테이블을 vacuum한다 (PG autovacuum_vacuum_threshold/scale_factor 기본값). PG는 launcher와 여러 worker로 나뉜다.
  테이블 lock은 기다리지 않고 시도해 실패하면 다음 회차로 넘긴다. PG처럼 실행 중에 충돌 lock 요청이 오면 스스로 취소하는 기능은 없다 (DDL이 끝날 때까지 기다린다).
  삽입 기반 autovacuum(PG 13+)은 visibility map·freeze가 없어 두지 않는다. 설정값은 구조체로 받고 13단계에서 서버 설정으로 노출한다.
- 통계 뷰 pg_stat_user_tables(relid, relname, n_tup_ins, n_tup_upd, n_tup_del, n_live_tup, n_dead_tup, last_vacuum, last_autovacuum, vacuum_count, autovacuum_count)는 읽기 전용 가상 relation이다. 시각은 timestamp(UTC)로 낸다 (timestamptz 없음).
- vacuum은 heap의 죽은 튜플과 인덱스의 죽은 엔트리를 함께 정리하고, 빈 B+Tree 페이지를 삭제한다.
- 64비트 xid이므로 wraparound 방지용 freeze는 필요 없다. 다만 오래된 CLOG를 잘라내기 위한 커밋 확정 처리는 이후 추가한다.
- 정리 기준(horizon): 각 트랜잭션이 자기 스냅샷의 xmin을 실행 중 목록에 등록한다 (PG의 MyProc->xmin). horizon = min(등록된 xmin, 실행 중 xid, next_xid).
  xmax가 horizon 이전에 커밋된 튜플과 xmin이 abort된 튜플이 죽은 튜플이다.
- 처리 순서(PG lazy vacuum 단순화): heap prune(죽은 튜플을 DEAD line pointer로, 페이지 압축) → 인덱스 일괄 삭제 → DEAD를 UNUSED로. 각 단계는 WAL 기록.
- vacuum은 ShareUpdateExclusive 테이블 lock을 잡는다 (동시 DML 허용). 페이지 압축은 exclusive 페이지 lock으로 충분하다.
  근거: 모든 읽기가 lock 아래에서 튜플을 복사하므로 PG의 cleanup lock(다른 pin 없음)이 필요 없다.
- FSM은 vacuum이 갱신하는 메모리 기반 맵이다. 영속화와 WAL 기록을 하지 않고, 재시작 후 다음 vacuum까지 비어 있다.
  근거: FSM은 참고 정보라 오래된 값이어도 정합성에 영향이 없다 (PG FSM도 WAL로 엄밀히 보호되지 않는다).
- B+Tree 페이지 삭제는 부모에 다른 자식이 있고 가장 오른쪽이 아닌 빈 leaf만 대상으로 한다 (부모 downlink 제거 = HALF_DEAD, 형제 링크 연결 = DELETED, right-link 유지).
  삭제된 페이지는 당분간 재사용하지 않는다 (재사용 시점 판단은 이후).

[내구성]
- WAL 기반. fsync 의미(파일 및 디렉토리 fsync)를 정확히 지킨다.
- WAL 레코드는 연산 단위 physiological 방식이다 (PG와 동일). 레코드는 rmgr(heap, btree, xlog, smgr)와 연산 종류, block ref 목록(필요 시 full page image 포함), main data로 구성하고, rmgr별 redo 함수로 재생한다. 복구는 redo만 한다 (undo 없음, 미완료 트랜잭션은 MVCC/CLOG가 처리).
  근거: 학습 우선. WAL이 작고, redo 의미를 직접 구현한다. 재생이 원래 실행과 같은 결과(같은 슬롯 등)를 내야 하는 부담을 감수한다.
- LSN은 WAL 스트림의 바이트 위치(u64)다.
- WAL 세그먼트는 16MB, 파일 이름은 timeline + 세그먼트 번호. 재활용하지 않고, 다 쓴 세그먼트는 삭제하며 새 세그먼트는 0으로 채워 만든다.
  근거: 재활용된 세그먼트의 옛 내용을 WAL 끝으로 오인하지 않으므로 WAL 블록 헤더가 필요 없다. 끝 판정은 CRC, 길이, prev_lsn 체인으로 한다.
- critical section(페이지 수정 후 WAL 기록 완료 전) 안의 오류, WAL 쓰기 실패, fsync 실패 시 프로세스를 abort하고 재시작 시 WAL로 복구한다 (PG의 PANIC, data_sync_retry=off와 동일).
  근거: fsync가 한 번 실패하면 커널이 dirty 데이터를 이미 버렸을 수 있어 재시도가 안전하지 않다 (fsyncgate). 라이브러리 코드의 이 abort는 unwrap/expect 금지 규칙과 별개의 의도된 종료다.

[프로세스 모델]
- 멀티스레드, 세션당 스레드.
  근거: 동기 코드로 단순하게 유지하고 락 대기 시 블로킹을 허용하기 위함.
- 세션 상태(트랜잭션, 스냅샷, 설정)는 스레드가 아닌 Session 구조체에 둔다.
  근거: 나중에 스레드 풀 방식으로 전환할 여지를 남기기 위함.
- max_connections로 연결 수를 제한한다.
- 패닉 시 프로세스 전체 abort, 재시작 시 WAL로 복구 (panic = "abort").
  근거: latch를 쥔 채 패닉한 스레드가 공유 메모리를 불일치 상태로 남길 수 있다. PG의 백엔드 크래시 시 전체 리셋 정책과 동일.
- 스토리지/실행/네트워크 모두 동기 I/O. tokio는 사용하지 않는다.

[테스트]
- SQL 계층: sqllogictest 형식. 같은 테스트 파일을 실제 PostgreSQL에 실행해 기대 결과를 생성하고 호환성을 검증한다.
  - 비교용 PostgreSQL은 반드시 C 정렬로 생성한다 (initdb --locale=C, 인코딩 UTF-8).
  - 순서 비보장 결과는 rowsort.
- sqllogictest가 검증하지 못하는 영역은 별도 테스트로 다룬다:
  - 동시성: 다중 세션을 섞어 실행하는 격리 수준, FK 경쟁, deadlock 검출 테스트 (PG isolation tester 유사)
  - 크래시 복구: 임의 시점 강제 종료(kill -9) 후 재시작 및 정합성 검증
    통합 테스트가 자기 자신을 작업 모드로 재실행하고 SIGKILL로 종료한다 (별도 테스트 바이너리 없음).
  - HA: 전환 중 강제 종료, 노드 정지, reader 지연 상황에서의 정합성 검증
- 특정 코드 지점에서 멈추거나 죽어야 하는 테스트(예: fencing 검사 직후 쓰기 직전의 정지)는 failpoint로 재현한다 (fail 크레이트 등, 테스트 빌드에서만 활성화).
- B+Tree, 페이지 포맷 등은 proptest로 속성 기반 테스트.

[HA 개발 및 테스트 환경]
- 공유 스토리지가 없으므로, HA 기능은 한 서버에서 여러 프로세스(writer, reader, standby)가 같은 디렉토리를 공유하는 방식으로 개발하고 테스트한다.
- 장애 시뮬레이션:
  - kill -9: 노드 다운
  - kill -STOP / kill -CONT: 응답 없이 멈췄다가 되살아나는 노드 (lease 및 fencing 검증용)
- XFS/ext4를 여러 서버에서 동시에 마운트하면 파일시스템이 손상된다. 실제 다중 서버 공유 스토리지는 별도 결정 사항으로 남긴다.
</decisions>

<ha_and_backup_design>
[전체 구성] (ha 설치 모드에서만 활성화)
- 공유 스토리지 + 단일 writer + 다중 reader.
- WAL을 별도 스토리지로 전송하고 그쪽에서 재생하는 대기(standby) 사본을 유지한다.
- 장애 시 대기 사본으로 전환한다.
- 백업과 WAL 아카이브는 대기 사본 쪽에서 수행해 운영 노드 부하를 줄인다.

[역할 분담]
- 단순 디스크 고장은 RAID/스토리지 이중화에 맡기며 이 프로젝트의 범위에서 제외한다.
- DB 레벨 WAL 복제는 공유 스토리지 전체 장애 및 재해 대비 용도로 한정한다.

[복제 원칙]
- 복제는 데이터 파일 블록 복사가 아니라 WAL 전송 + 재생 방식으로 한다.
  근거: 블록 단위 비동기 복사는 쓰기 순서가 깨지면 복구 불가능한 사본을 만들 수 있다. WAL 재생 방식은 항상 특정 LSN 시점의 일관된 상태를 보장한다.
- reader 노드와 대기 사본의 WAL 재생 로직은 같은 코드를 공유한다.

[복제 모드] (Oracle Data Guard 보호 모드와 유사)
- async: 커밋이 대기 사본을 기다리지 않는다. 장애 시 데이터 손실 가능(RPO > 0).
- sync: 대기 사본이 WAL을 flush했다는 응답을 받은 뒤 커밋 완료. 대기 사본 장애 시 async로 자동 강등하고 로그에 남긴다.
- sync_strict: 대기 사본 장애 시 강등하지 않고 커밋을 차단한다. 손실 0 보장.
- 커밋 대기 지점은 대기 사본의 WAL flush 시점으로 한다 (재생 완료까지 기다리지 않음).
- 구현 순서: async 먼저, 이후 sync, sync_strict 추가.
- 목표와 기본 모드(r24): 평상시 RPO 0, RTO 30초 안팎. 기본 모드는 sync다. sync_strict와 async는 설정으로 고른다.
  근거: 노드 2개 구성에서 sync_strict가 기본이면 대기 사본 하나의 장애가 곧 쓰기 중단이다. sync는 대기 사본이 살아 있는 동안 손실이 없고, 강등된 구간에서만 RPO > 0이다 (Data Guard Maximum Availability와 같은 선택).
- 설정(r24, 운영 노드): replication_mode = async | sync | sync_strict(기본 sync), sync_timeout(기본 10s). max_wal_senders = 0이면 replication_mode는 의미가 없고(대기하지 않음), sync_strict에 max_wal_senders = 0이면 기동을 거부한다.
- 커밋 대기 위치(r24): 커밋 레코드를 로컬에 flush한 뒤, 트랜잭션을 실행 중 목록에서 빼기 전에 기다린다 (PG SyncRepWaitForLSN과 같음). 기다리는 동안 다른 트랜잭션에는 아직 진행 중으로 보이고 잠금도 쥐고 있다. 커밋(과 파일 삭제를 동반한 abort)만 기다린다.
  한계: 기다리는 중에 운영 노드가 죽으면 그 커밋은 로컬 WAL에는 있으므로 재기동하면 커밋된 것으로 보인다 (PG와 같음).
- 동기 대기 사본(r24): 따라잡은 대기 사본 중 아무나 하나가 커밋 LSN까지 flush했다고 보고하면 커밋이 끝난다 (PG synchronous_standby_names = 'ANY 1 (*)'). 대기 사본 이름별 우선순위는 두지 않는다.
  따라잡음: sender가 flush된 WAL을 모두 보냈고 대기 사본이 그 지점까지 flush했다고 보고한 때 (PG walsender의 catchup → streaming). 그 전의 대기 사본은 커밋을 기다리게 하지 않는다.
- sync의 강등과 복귀(r24): 따라잡은 대기 사본이 하나도 없으면 강등 상태이고 커밋은 기다리지 않는다. 강등되는 때는 마지막 동기 대기 사본의 연결이 끝났을 때(wal_sender_timeout 포함)와, 어떤 커밋이 sync_timeout을 넘겨 기다렸을 때다. 뒤의 경우 모든 대기 사본이 다시 따라잡아야 한다. 강등과 복귀는 로그에 남긴다.
  근거: 연결은 살아 있는데 flush가 멈춘 대기 사본(디스크 정지 등)을 wal_sender_timeout(60초)보다 빨리 떼어 내야 RTO 목표에 맞는다 (Data Guard NET_TIMEOUT과 같은 역할).
- sync_strict(r24): 강등하지 않는다. 따라잡은 대기 사본이 없으면 커밋은 기다린다 (기동 직후 포함). 서버 종료가 기다리는 커밋을 WARNING과 함께 풀어 주며, 그 커밋은 로컬에는 이미 커밋되어 있다 (PG가 대기 취소 때 하는 것과 같음). 문장 취소가 없으므로 그 밖에 푸는 방법은 대기 사본을 붙이는 것뿐이다.
- pg_stat_replication.sync_state(r24): 따라잡아 커밋이 기다리는 대상인 대기 사본은 'sync', 그 밖(모드가 async이거나 아직 따라잡는 중)은 'async'. PG는 ANY에서 'quorum'을 보이지만 대상이 사실상 하나라 'sync'로 둔다.

[전환과 fencing]
- 기본은 수동 전환(승격 명령). 자동 전환은 fencing 구현 후에만 활성화한다.
- fencing은 epoch + lease 방식:
  - 승격 시 epoch를 증가시켜 공유 control 파일과 WAL에 기록한다.
  - writer는 공유 스토리지에 대한 모든 쓰기(WAL flush, 데이터 페이지 flush, control 파일 갱신) 직전에
    자신의 epoch가 최신인지, lease가 유효한지 확인하고, 아니면 즉시 스스로 abort한다.
    근거: 멈췄다 깨어난 옛 writer가 버퍼 풀의 dirty page를 쓰면 새 writer의 데이터 파일이 조용히 오염된다. WAL만 막아서는 부족하다.
  - writer는 lease 만료 전에 스스로 모든 쓰기를 중단한다. 새 writer는 옛 lease 만료 시각 + 시계 오차 여유를 기다린 뒤 승격한다.
  - 한계: "검사 → 프로세스 정지 → 쓰기" 사이의 창(TOCTOU)은 lease만으로 완전히 막을 수 없다.
    실제 다중 서버 환경에서는 스토리지 레벨 fencing(SCSI-3 Persistent Reservation, NVMe reservation, 스토리지 측 epoch 검증)이 필요하며,
    이는 다중 서버 공유 스토리지 방식 결정 때 함께 정한다. 파일 접근 trait의 fencing 토큰이 그 연결 지점이다 (Oracle RAC가 I/O fencing과 node eviction을 함께 쓰는 이유와 같다).
  - 테스트는 failpoint로 이 창을 의도적으로 재현해, 현재 구현의 보호 범위와 한계를 문서화한다.
- 자동 전환의 판단은 두 노드가 아닌 별도의 witness가 한다 (split-brain 방지).
- 승격 시 timeline ID를 증가시켜 WAL 이력의 분기점을 기록한다 (PG timeline과 동일). 대기 사본의 승격에 해당한다. 공유 스토리지의 reader 승격은 timeline을 유지한다 (r30).

[fencing과 자동 전환 세부] (r25, 18단계)
- 켜기: 노드 설정에 witness_address가 있으면 fencing과 자동 전환이 켜진다 (ha 설치 모드). 없으면 지금까지와 같다 (고정 토큰, 검사 없음, 수동 전환만).
- lease의 권위는 witness다: 운영 노드는 witness에 갱신을 요청해 lease를 받는다. 2단계의 운영 노드와 대기 사본은 저장소를 공유하지 않으므로 공유 control 파일 대신 witness의 상태 파일이 현재 epoch와 leader를 갖는다. 각 노드는 자기 control 파일에 epoch를 기록한다.
  WAL의 epoch는 22단계에서 EPOCH 레코드로 남긴다(r30). 공유 스토리지 구성(3단계)에서는 공유 control 파일이 epoch의 공유 기록이다.
- lease 시간: lease_time(기본 10s), 갱신 주기는 그 1/3. 노드는 요청을 보낸 시각부터 lease_time만 유효하다고 보고, witness는 응답한 시각부터 lease_time + lease_margin(기본 2s, 시계 속도 오차 여유)이 지나야 다른 노드를 leader로 만든다. 단조 시계의 경과 시간만 쓰고 노드 사이의 벽시계는 비교하지 않는다.
  근거: RTO 30초 목표(r24)에서 감지 12초 + 승격 수 초로 여유가 있다. 요청 시각 기준이라 노드 쪽이 항상 먼저 만료된다.
- 쓰기 직전 검사: ha 모드의 저장소 backend(cluster::FencedBackend)는 모든 변경 연산(write, create, remove, truncate) 직전에 토큰의 epoch가 현재 epoch와 같은지, lease가 유효한지 검사하고, 아니면 프로세스를 abort한다 (FATAL 로그). sync와 읽기는 검사하지 않는다.
  멈췄다 깨어난(kill -STOP/-CONT) 옛 운영 노드는 다음 쓰기에서 abort한다. 재기동한 옛 운영 노드는 기동 복구가 페이지를 쓰기 전에 lease를 받아야 하므로, witness가 다른 leader를 알려 주면 기동을 거부한다.
- witness: `tidemark witness -D <dir>` 프로세스. 노드와는 복제 채널과 같은 프레임과 HMAC 인증(r16)으로 통신한다. 상태 파일(epoch, leader 이름)은 lease를 주거나 leader를 바꾸기 전에 fsync한다. leader가 없는 새 클러스터에서는 처음 요청한 운영 노드가 epoch 1의 leader가 된다. witness가 재시작하면 lease_time + lease_margin 동안은 기존 leader의 갱신만 받는다.
  한계: witness는 하나다 (witness가 죽어 있으면 운영 노드는 lease가 만료될 때 멈춘다; witness 이중화는 범위 밖).
- 자동 승격: leader의 lease가 witness 쪽에서 만료되면(마지막 응답 + lease_time + lease_margin), witness는 연결되어 있는 대기 사본 중 flush 위치가 가장 앞선 것을 골라 epoch + 1과 leader 변경을 상태 파일에 기록한 뒤 승격을 지시한다. 대기 사본은 16단계의 승격 절차를 같은 프로세스에서 실행하고 새 epoch를 control 파일에 기록한다.
  대상은 leader가 마지막 갱신에서 동기 상태(r24의 따라잡은 대기 사본)라고 보고한 대기 사본뿐이다. 그런 대기 사본이 없으면 자동 승격하지 않고 로그만 남긴다. witness 설정 failover_allow_data_loss = on이면 이 조건을 끈다 (async 구성용).
  근거: 강등된 구간의 커밋이 없는 대기 사본을 자동 승격하면 RPO 0 목표가 깨진다 (Data Guard fast-start failover가 동기화된 대기 사본에만 전환하는 것과 같음).
  sync 모드의 운영 노드는 강등(r24)을 witness에 알리고 응답을 받은 뒤에 기다리던 커밋을 푼다 (Data Guard가 observer 확인 뒤 비동기화 상태로 가는 것과 같음). witness에 닿지 못하면 lease 만료가 먼저 온다.
- 옛 운영 노드: 수동 전환과 같다. 정상 종료했으면 make-standby로, 죽었으면 새 베이스 백업으로 대기 사본을 만든다 (pg_rewind 없음).
- failpoint: fail 크레이트 대신 자체 구현(cluster::failpoint)을 쓴다. 환경 변수 TIDEMARK_FAILPOINTS=`이름=동작;...`(동작: `abort`, `sleep:<ms>`, `wait:<파일>` — 그 파일이 있는 동안 멈춤)로 켜고, debug 빌드(debug_assertions)에만 들어간다.
  근거: 통합 테스트는 서버 바이너리를 따로 띄우므로 프로세스 밖에서 켤 수 있어야 하고, `cargo test`가 만드는 dev 빌드에서 그대로 동작해야 한다. release 빌드에는 코드가 없다.
  검사 직후 쓰기 직전의 지점(`fence-checked`)에서 멈춘 옛 운영 노드의 쓰기는 깨어난 뒤 그대로 나간다. 이 한계(TOCTOU)는 테스트로 재현해 문서화하고, 막는 것은 스토리지 레벨 fencing의 몫이다.

[witness 프로토콜과 노드 동작] (r26, 18단계)
- 설정 위치: lease_time과 lease_margin은 witness의 설정이다. lease 시간은 승인(Lease, Promote 응답)에 실려 가므로 노드가 witness가 가정하는 것보다 긴 lease를 쓸 수 없다. 노드는 받은 시간의 1/3마다 갱신한다. 갱신 요청의 timeout도 1/3이고, 실패한 뒤 다음 시도는 1/10 뒤다.
- 교환: 모든 교환은 노드의 요청 하나와 witness의 응답 하나다. witness는 대기 사본의 heartbeat(Beat)에 답하면서 승격을 정하므로 노드에 먼저 접속하지 않는다. "연결된 대기 사본"은 마지막 heartbeat가 lease_time 이내이고 연결이 열려 있는 것이다. flush 위치가 같으면 먼저 요청한 대기 사본을 승격한다.
- Promote 응답은 새 leader의 첫 lease를 함께 실어, 승격 자체의 쓰기도 lease 아래에 있게 한다.
- 갱신은 leader 이름과 정확히 현재 epoch일 때만 승인한다. leader 이름에 다른 epoch이면 오류다 (같은 이름의 두 번째 노드, 다른 클러스터의 상태 파일). 그래서 노드는 lease를 쓰기 전에 epoch를 control 파일에 기록한다.
  결과: 첫 leader가 승인 뒤 epoch 1을 기록하기 전에 죽으면 운영자가 witness.state를 지울 때까지 막힌다 (새 클러스터에서만 생기므로 해가 없다).
- leader가 없는 클러스터의 첫 운영 노드는 epoch = max(witness의 epoch, 노드 control 파일의 epoch) + 1을 받는다. witness 디렉토리를 잃어도 epoch가 뒤로 가지 않는다.
- 승격 지시를 받고 운영 노드로 올라오기 전에 죽은 대기 사본(leader 이름으로, leader의 lease가 만료된 뒤 heartbeat하는 대기 사본)에는 같은 epoch로 다시 승격을 지시한다. 이때 다른 대기 사본은 failover_allow_data_loss가 아니면 승격하지 않는다 (새 leader가 sync 목록을 보고한 적이 없다).
- sync 목록은 저장하지 않는다: witness가 재시작하면 leader가 한 번 갱신할 때까지 승격 대상이 없다.
- 노드 이름(cluster_name): 1~63바이트, 공백과 제어 문자 없음, 클러스터 안에서 유일. witness_address가 있으면 cluster_name과 replication_secret_file이 필수다. witness 채널의 비밀은 replication_secret_file이다 (r16의 노드 간 공유 비밀 하나; 별도 설정 없음).
- 운영 노드 기동: witness에 닿지 못하면 1초마다 다시 요청하고(서로 다른 실패는 한 번씩 로그) 응답이나 신호를 기다린다. 다른 leader를 알려 주는 응답이나 거절(leader 이름에 다른 epoch, 인증 실패)이면 기동이 실패한다.
  근거: 노드와 witness를 어떤 순서로 띄워도 되게 한다.
  갱신 스레드는 기동 복구 전에 시작한다 (복구가 lease보다 길 수 있다).
- 갱신 응답이 다른 leader를 알려 주면 lease를 버리고 바로 abort한다 (FATAL "lost the writer lease"). 다음 쓰기까지 기다리지 않는다.
  근거: 그동안 클러스터가 떠난 이력을 읽기 결과로 내보낸다.
- fencing은 운영 노드 경로에만 건다. 대기 사본은 lease 없이 고정 토큰으로 쓰고, 첫 lease는 Promote 응답으로 받는다. restore, initdb, make-standby는 어떤 서버도 열지 않은 클러스터에서 돌므로 witness에 묻지 않고 control 파일의 epoch를 유지한다.
- 대기 사본의 heartbeat: 일관 지점에 닿은 뒤부터 1초마다(설정 아닌 상수) 보낸다. 승격될 수 없는 대기 사본은 후보가 아니다.
- 승격되는 대기 사본은 Promote 응답의 lease를 남은 재생보다 먼저 갱신하기 시작하고, 대기 사본 모드를 끝내는 control 파일 쓰기 한 번에 새 epoch를 함께 기록한다. 그 쓰기 전에 죽으면 witness가 다시 승격을 지시하고, 뒤에 죽으면 그 epoch의 lease를 요청하는 운영 노드로 기동한다.
- 계획 전환(resign): 운영 노드의 정상 종료는 종료 체크포인트와 sender의 남은 WAL 전송 뒤에 Resign{이름, epoch, sync 목록, WAL 끝}을 보내 lease를 바로 만료시킨다. witness는 heartbeat의 flush 위치가 그 WAL 끝 이상인 동기 대기 사본만 다음 heartbeat에서 승격한다. resign의 sync 목록은 갱신을 멈춘 순간(sender가 끊기기 전)의 것이다.
  근거: 종료 때 기다리던 커밋은 대기 사본의 flush 없이 풀리고(r24), WAL 끝이 없는 대기 사본은 옛 운영 노드가 따라갈 수도 없다.
  witness는 resign 때 상태 파일을 쓰지 않는다: 대기 사본이 승격될 때까지 leader가 기록에 남으므로, 먼저 다시 기동한 leader는 lease를 되찾는다.
- ha 모드의 수동 승격: `tidemark promote`는 tidemark.conf에 witness_address가 있으면 거절한다. witness_address를 -c로 받은 서버는 promote 파일을 무시한다 (WARNING). 전환은 운영 노드의 정상 종료로 한다.
- 강등(r25 보충): 커밋은 빈 sync 목록을 보고한 갱신의 응답을 받은 뒤에 풀린다. 대기 사본이 sync 목록에 들어온 것도 같은 방법으로 보고하지만 기다리지 않는다 (witness가 알기 전까지는 승격 대상이 아닐 뿐이다).

[공유 스토리지에서 writer/reader 조율] (PolarDB for PostgreSQL 방식)
- flush 제약: writer는 페이지 LSN이 붙어 있는(attached) 모든 reader의 재생 완료 LSN 이하일 때만 해당 페이지를 디스크에 쓴다 (r28: 붙기 전의 페이지는 reader의 안전 지점으로 다룬다).
  근거: reader가 디스크에서 자신이 보는 시점보다 미래 상태의 페이지를 읽는 일을 원천 차단한다.
  hint bit 변경은 FPI 정책에 따라 LSN을 전진시키므로 이 제약을 우회하지 않는다. 같은 체크포인트 주기 내의 이후 hint 변경은 LSN을 바꾸지 않지만, 가시성 판단이 스냅샷 우선이므로 정합성에 영향이 없다.
- 지연 재생: reader는 WAL을 읽으면 "페이지 → 해당 페이지를 변경한 WAL 위치 목록" 인덱스만 갱신하고, 실제 페이지 접근 시 page LSN부터 필요한 만큼만 적용한다.
  r27: reader는 WAL을 공유 스토리지에서 직접 읽는다 (복제 채널은 위치만 나른다). 버퍼 풀에 이미 있는 페이지에는 레코드를 바로 적용하고, 풀에 없는 페이지만 로드할 때 지연 재생한다. [reader 노드] 참고.
- reader 지연 한도를 두고, 초과한 reader는 클러스터에서 제외해 writer의 flush와 체크포인트가 막히지 않게 한다. [flush 제약과 reader 지연 한도](r28) 참고.
- 쓰는 도중의 페이지를 읽은 경우 체크섬 불일치로 감지하고 재시도한다.
- writer는 진행 중인 트랜잭션 정보를 주기적으로 WAL에 기록해 reader가 MVCC 스냅샷을 구성할 수 있게 한다 (PG hot standby의 running-xacts와 동일).
- reader는 자신의 가장 오래된 스냅샷 xmin을 writer에 보고하고, writer의 vacuum과 autovacuum은 이를 고려한다 (PG hot_standby_feedback과 동일).
  두 항목의 세부는 [reader 스냅샷과 xmin 피드백](r29).

[reader 노드] (r27, 19단계)
- WAL의 출처: reader는 공유 스토리지의 WAL(writer의 세그먼트 파일)을 직접 읽는다. 복제 채널은 위치만 나른다: writer의 flush 위치를 reader로, reader의 재생 위치와 아직 필요한 가장 오래된 LSN을 writer로.
  근거: PolarDB 방식. Aurora식 WAL 바이트 전송은 공유 스토리지에 이미 있는 것을 다시 보내고 reader에 개인 저장소가 필요하다.
- reader는 공유 스토리지에 아무것도 쓰지 않는다: 데이터 페이지, WAL, control 파일 모두. control 파일은 시작할 redo 지점을 찾으려고 읽기만 한다.
  reader의 버퍼 풀은 읽기 전용이다: dirty 표시는 아무 일도 하지 않고(메모리에서 설정한 hint bit는 eviction 때 사라진다), extend는 오류다.
- 인덱스(reader::WalIndex): 페이지 → 그 페이지를 바꾼 레코드의 시작 LSN 목록. full page image나 페이지 초기화를 담은 레코드는 그 페이지의 이전 항목을 대체한다. 레코드는 페이지를 쓸 때 WAL에서 다시 읽는다.
  체크포인트 레코드를 색인하면 그 redo 지점 이전 항목을 지운다 (디스크가 그 내용을 갖고 있다). 지우는 중에 디스크에서 읽은 페이지는 trim 지점이 바뀐 것으로 감지해 다시 읽는다.
- 상주 페이지: WAL을 따라가는 스레드가 레코드를 버퍼 풀에 있는 페이지에는 바로 적용하고, 풀에 없는 페이지만 로드할 때 지연 재생한다.
  근거: fetch가 따라잡으려고 페이지의 exclusive lock을 잡지 않으므로 다른 페이지를 쥔 질의와 lock 순서 문제가 없고, 풀을 통해 보는 페이지는 재생 위치보다 오래되지 않는다.
- 체크섬이 맞지 않는 페이지는 2ms 간격으로 50번 다시 읽은 뒤 오류로 보고한다 (쓰는 도중의 페이지).
- 따라가기: 체크섬과 prev_lsn 체인이 맞는 레코드는 writer가 flush를 알리기 전이라도 받아들인다. 알림이 없으면 50ms마다 WAL을 확인한다.
- 채널: reader는 Start 대신 Attach{timeline, needed, name}을 보낸다. 역할이 다르므로 reader는 동기 대기 사본이 되지 않는다. writer는 flush 위치가 전진할 때와 유휴 시 Keepalive{flushed}를 보내고, reader는 매번 답하며 자기 위치가 바뀌면 스스로도 보고한다(10ms마다 확인, r28): Feedback{flushed: needed, replayed}.
  sender는 reader가 필요로 하는 가장 오래된 LSN의 세그먼트부터 지우지 않는다 (대기 사본의 hold와 같음). timeline이 다르거나 지워진 세그먼트가 필요한 reader는 거절한다. reader도 max_wal_senders 하나를 차지한다.
- pg_stat_replication: reader는 state 'streaming', sync_state 'async', flush_lsn = replay_lsn인 행으로 보인다.
  한계: reader와 대기 사본을 구분하는 컬럼이나 state 값이 없다 (docs/notes.md 미결).
- 서버: `tidemark server -D <공유 디렉토리> --role reader [--config <파일>] [-c name=value]...`. 디렉토리의 tidemark.conf는 writer의 것이므로 reader의 설정(port, primary_address, cluster_name, replication_secret_file)은 --config에서 읽는다. --config가 없으면 디렉토리의 파일을 읽고 다른 값은 -c로 덮어쓴다.
  --role은 writer(기본) | reader. 대기 사본은 여전히 control 파일로 정해진다. 대기 사본의 디렉토리에서 reader는 거절한다. primary_address가 없으면 경고와 함께 붙지 않은 채로 실행한다 (안전하지 않으므로 질의를 받지 않는다, r28).
- 한계: 생성하는 WAL을 아직 읽지 않은 relation은 디스크에서 0으로 채운 블록으로 보인다 (reader의 카탈로그도 아직 그 relation을 모른다).

[flush 제약과 reader 지연 한도] (r28, 20단계)
- 제약: writer는 페이지 LSN이 붙어 있는 reader들의 재생 위치 최솟값 이하일 때만 그 페이지를 쓴다. 최솟값은 wal::ReaderSet(WAL이 소유, SyncRep과 같은 자리)에 reader의 sender가 넣고, BufferPool::flush_frame이 검사한다. reader가 없으면 atomic load 하나다. bgwriter는 보류된 페이지를 건너뛴다.
- 꼭 써야 하는 쓰기는 기다린다: eviction의 victim이 보류되면 WAL을 그 페이지 LSN까지 flush하고(reader는 flush된 WAL만 재생한다) reader를 기다린다. 체크포인트는 reader가 flush 위치까지 재생하기를 기다린 뒤 다시 쓴다 (최대 20회).
- 지연 한도: reader_flush_timeout(기본 5s, 0은 허용하지 않음) 뒤에도 뒤처진 reader는 제외한다. reader_max_lag(MB, 단위 없이; 기본 0 = 한도 없음)보다 뒤처진 reader는 보고하는 즉시 제외한다. 제외된 reader는 더 이상 최솟값에 들지 않고, sender가 오류를 보낸 뒤 연결을 끊는다.
  근거: "모든 victim의 flush가 보류될 때"의 선택지 (a) Exhausted, (b) 대기, (c) 뒤처진 reader 제외 중 (b)를 제한 시간까지 한 뒤 (c). Exhausted는 세션이 어쩔 수 없는 이유로 실패하는데, reader는 보통 수 ms 뒤처져 있을 뿐이다.
- reader는 위치가 바뀌면 10ms 안에 보고한다 (eviction이 그것을 기다린다).
- 안전 지점: 제약은 reader가 붙어 있는 동안만 성립한다. 붙기 전에 쓰인 페이지는 그때 writer의 flush 위치까지의 것이다. writer가 reader를 제약에 넣은 뒤 처음 보내는 flush 위치가 그 reader의 안전 지점이다(Reader::attached). reader는 붙어 있고 안전 지점까지 재생했으면 안전하다(Reader::is_safe; 로그 "reader is consistent with the writer's disk at X"). 연결을 잃으면 이유와 관계없이 해제된다. primary_address가 없는 reader는 안전하지 않다. 질의는 안전한 reader만 받는다 (r29).
- 제외된 reader는 끊긴 reader와 같이 다루고 프로세스는 유지한다: 들은 WAL까지 재생한 뒤 다시 붙어 새 안전 지점을 받는다. 제외 알림(sender::EXCLUDED)에는 의존하지 않는다 (writer가 바로 닫으므로 reset에 묻힐 수 있다).
  근거: 레코드는 디스크 내용과 관계없이 LSN 순으로 적용되므로 풀의 페이지는 유효하고, 재시작은 redo 지점부터 WAL을 다시 색인할 뿐이다.
- WAL 없음: 필요한 세그먼트가 지워져 writer가 attach를 거절하면 reader는 따라잡을 수 없다: FATAL 로그 뒤 오류로 종료한다. 다시 기동하면 writer의 현재 redo 지점부터 시작한다 (재기동은 운영자나 supervisor의 몫; 프로세스 안에서 다시 시작하지 않는다).
- 한계: reader는 다시 실행되거나 연결 timeout(wal_receiver_timeout)이 되어야 자신이 붙어 있지 않음을 안다. 멈췄다 깨어난 reader는 그전에 미래의 페이지를 읽을 수 있다 (Reader::future_reads로 센다; r29에서 그 문장의 오류).

[reader 스냅샷과 xmin 피드백] (r29, 21단계; PG hot standby, PolarDB와 비교)
- running-xacts 레코드: Xact rmgr, info 3, 블록 없음, main data `next_xid u64 | count u32 | xids u64...`. redo할 것이 없고 복구와 대기 사본은 지나친다. 기록 시점:
  - 모든 체크포인트가 redo 지점을 정한 직후 (복구 종료와 종료 체크포인트 포함; PG는 종료 때 생략하고 "실행 중 없음"으로 본다). control 파일의 redo 지점에서 시작하는 reader는 먼저 하나를 읽는다.
  - checkpointer가 15초마다, 마지막 기록 뒤 WAL이 늘었으면 flush와 함께 (running_xacts_interval, 설정 아님; PG LOG_SNAPSHOT_INTERVAL_MS, PG에서는 bgwriter가 한다).
  - reader가 붙을 때 (아래 "준비").
  reader가 없어도 항상 기록한다 (wal_level 없음; 체크포인트마다 작은 레코드 하나).
  목록은 커밋을 막지 않고 뜬다 (PG와 같음): 목록의 xid의 COMMIT/ABORT 레코드가 목록 레코드보다 앞에 있을 수 있다.
  기각: 목록을 정확히 하려고 커밋 레코드 삽입 동안 실행 중 목록의 lock을 잡는 것 (그 lock 아래에서 commit log 페이지 I/O가 날 수 있다).
- reader의 알려진 xid: next(본 가장 큰 xid + 1)와 실행 중으로 보는 xid 집합. WAL을 따라가는 스레드가 관리한다.
  - xid >= next인 레코드는 적용하기 전에 next부터 그 xid까지 모두 추가한다 (PG RecordKnownAssignedTransactionIds).
  - COMMIT/ABORT는 commit log 페이지를 바꾼 뒤 그 xid를 뺀다 (상태 조회는 writer처럼 집합을 먼저, 그다음 commit log를 본다).
  - running-xacts 레코드는 그 next_xid 미만이면서 목록에 없는 xid를 모두 뺀다 (끝났거나 writer 크래시로 잃은 것; PG는 가장 오래된 실행 중 xid 미만만 정리). 집합이 준비된 뒤에는 목록의 xid를 추가하지 않는다.
  스냅샷은 그 복사본이다: xmax = next, 실행 중 = 집합.
- 준비: 집합은 안전한 동안(r28) 처음 만난 running-xacts 레코드에서 시작한다: commit log 상태가 아직 진행 중인 목록의 xid + 시작 이후 본, 목록의 next_xid 이상인 xid. commit log는 그때부터만 정확하다 (안전 지점 전에는 디스크의 페이지가 reader의 미래일 수 있다).
  15초를 기다리지 않도록 reader가 붙으면 writer가 기록한다: reader는 writer의 첫 Keepalive(안전 지점) 전에는 보고하지 않고, writer는 reader의 첫 보고 때 기록하고 flush한다.
  근거: 붙은 직후에 기록하면 레코드가 안전 지점 앞에 놓이고, 첫 Keepalive 직후에 기록하면 공유 WAL을 앞서 읽는 reader가 안전 지점을 알기 전에 그 레코드를 지나칠 수 있다.
- reader의 트랜잭션 관리자: 알려진 xid와 reader 풀로 읽는 commit log 위의 TransactionManager 구현. xid 발급은 오류다. 상태: 알려진 실행 중이면 진행 중, 아니면 commit log, 거기서 진행 중인데 next 미만이면 abort (크래시 뒤와 같음).
- reader의 질의: SQL 계층이 reader의 풀과 트랜잭션 관리자 위에서 읽기 전용으로 돈다. 쓰기, DDL, VACUUM, 베이스 백업, WAL 함수는 25006 "cannot execute X in a read-only transaction" (PG 문구; PG는 VACUUM과 WAL 함수를 "... during recovery"/55000으로 낸다). pg_current_wal_lsn()은 재생 위치를 돌려준다 (PG는 복구 중 오류이고 pg_last_wal_replay_lsn()을 쓴다).
  클라이언트는 reader가 안전하고 준비됐을 때만 받고, 아니면 전과 같이 57P03으로 거절한다.
  검사는 문장마다 한다: 시작 전에 안전하고 스냅샷이 있어야 하고, 끝날 때 여전히 안전하며 미래 읽기(재생 위치보다 새로운 디스크 페이지, reader의 세션이 함께 쓰는 수)가 없어야 한다. 결과는 문장이 끝날 때까지 모은 뒤 보내므로 그 사이에 읽은 것은 클라이언트에 가지 않는다. 실패하면 57P03 ERROR이고 열린 블록을 실패시킨다.
  근거: PG 대기 사본은 즉시 재생하므로 이런 상태가 없다. 57P03은 클라이언트에게 다시 시도하거나 다른 노드로 가라는 뜻이다.
  reader에서 설정한 hint bit는 메모리에만 남는다 (읽기 전용 풀).
- xmin 피드백: Feedback의 세 번째 필드 xmin(u64, 0 = 없음: 대기 사본이거나 아직 스냅샷이 없는 reader). 값은 열린 스냅샷의 가장 작은 xmin, 없으면 가장 오래된 알려진 실행 중 xid(없으면 next). 바뀔 때마다(최대 10ms마다, 재생 위치와 함께) 다시 보낸다.
  writer의 sender는 그 값을 reader 연결 몫으로 실행 중 목록의 등록된 xmin에 넣고 연결이 끝나면 뺀다. 그래서 writer의 vacuum과 autovacuum이 지킨다 (hot_standby_feedback = on 고정; 슬롯이 없어 reader가 떨어진 동안은 지키지 않는다). writer의 horizon보다 오래된 값도 그대로 받는다 (PG도 슬롯 없이는 같다): 이미 지운 튜플은 아래 충돌로 처리한다.
- 충돌: 재생은 문장을 기다리지 않는다 (PG는 max_standby_streaming_delay까지 기다린 뒤 취소). 문장은 40001 "canceling statement due to conflict with recovery"로 실패하고 다시 시도할 수 있다. 열린 블록도 실패한다.
  - vacuum이 지운 행: writer의 vacuum은 보고된 xmin을 지키므로 writer가 모르는 스냅샷(첫 보고 전에 뜬 것, reader가 끊긴 동안 유지한 것)에서만 생긴다.
    heap PRUNE 레코드는 main data로 지운 버전들을 죽게 만든 커밋된 삭제의 가장 새로운 xid를 싣는다 (u64, 아무도 볼 수 없던 것뿐이면 0: abort된 삽입, 한 트랜잭션이 넣고 지운 것; PG snapshotConflictHorizon). 레코드 형식 변경이다: PRUNE에는 main data가 없었고, redo는 이 값을 무시한다.
    따라가는 스레드는 레코드를 적용하기 전에 xmin이 그 xid 이하인 열린 스냅샷을 모두 표시한다 (PG 규칙). 문장의 결과는 끝날 때까지 보내지 않으므로 표시는 문장이 끝난 뒤 한 번 본다: 표시되었으면 결과나 오류와 관계없이 40001. 새 스냅샷(READ COMMITTED의 다음 문장, 새 트랜잭션)은 표시 없이 시작한다.
    기각: 가시성 검사마다 확인하는 것 (더 일찍 취소하지만 스냅샷이 공유 플래그를 access method 끝까지 들고 다녀야 한다).
  - writer에서 drop된 relation: reader의 인덱스는 그 relation을 지우는 COMMIT에서 relation의 레코드를 잊고 파일 id를 dropped로 영구히 기억한다 (id는 재사용하지 않는다). 버퍼는 pin된 것을 빼고 버리며, pin된 것은 그대로 두었다가 다른 안 쓰는 페이지처럼 나중에 나간다.
    이후 풀에 없는 그 relation의 페이지와 길이는 거절한다 (BufferError::Dropped → 40001). 파일은 아직 읽힐 수 있지만(reader가 열어 두었고 writer는 unlink만 한다) 잊은 레코드 없이는 낡은 페이지다. 파일이 없는 것도 같은 오류다 (writer는 커밋 직후 unlink하므로 reader가 재생하기 전일 수 있다). reader는 drop을 재생할 때 파일 핸들을 닫는다(StorageBackend::forget).
    기각: PG처럼 relation lock을 재생하는 것 (AccessExclusive의 WAL 기록, reader의 lock 테이블, 대기와 취소 정책). 모든 reader가 커밋을 재생할 때까지 writer가 unlink를 미루는 것 (reader 위치에 묶인 pending-delete 큐가 필요).
  - B+Tree 페이지 재사용 충돌은 없다 (삭제된 페이지를 재사용하지 않는다, r8).

[reader 승격] (r30, 22단계; PolarDB for PostgreSQL의 공유 스토리지 replica online promote, Oracle RAC의 instance recovery와 비교)
- 승격: witness가 reader에게 다음 epoch의 leader를 지시하면, reader는 reader 모드를 끝내고 같은 프로세스에서 같은 공유 디렉토리로, 지시와 함께 온 lease 아래 writer로 기동한다. 기동은 일반 기동이다: control 파일의 redo 지점부터 크래시 복구 → 복구 종료 체크포인트 (승격된 대기 사본(r22)이 일반 기동 경로를 쓰는 것과 같다).
  트레이드오프: PolarDB는 replica의 버퍼 풀을 유지하고 적용하지 않은 WAL만 재생한다 (더 빠르다). 여기서는 RTO가 크래시 복구 시간(체크포인트 거리로 제한)이고, writer 재시작이 이미 검증하는 것 밖의 새 위험이 없다.
- 새 timeline 없음: 공유 WAL의 이력은 하나이고 새 writer는 복구가 끝난 곳에서 이어 쓴다. 옛 writer의 대기 사본은 그 이력의 유효한 접두이므로 timeline 전환 없이 새 writer를 따른다 (PolarDB도 timeline을 유지한다. PG 대기 사본 승격은 WAL이 갈라질 수 있어 timeline을 나눈다).
- fencing은 r25 그대로다: witness는 옛 leader의 lease와 margin이 끝난 뒤에만 승격을 지시하고, 멈췄던 writer는 다음 쓰기에서 abort한다. 공유 control 파일이 실제로 epoch의 공유 기록이 된다.
- WAL의 epoch: lease 아래의 writer는 기동할 때마다 복구 뒤, 복구 종료 체크포인트 전에 EPOCH 레코드(Xlog rmgr, info 4, main data = epoch u64 LE, redo 없음)를 쓴다. epoch가 바뀔 때만이 아니라 매번 쓰므로 control 파일 쓰기와 레코드 사이의 크래시 창이 없다.
  reader는 본 가장 높은 epoch(시작 시 control 파일, 이후 레코드)를 유지하고, 그보다 오래된 epoch의 writer에는 붙은 것으로 치지 않는다: 멈췄다 깨어난 옛 writer는 다음 쓰기에서 abort할 때까지 네트워크에서 응답한다.
- witness의 후보: reader는 대기 사본처럼 heartbeat하며 역할을 싣는다: Beat{name, flushed, reader}. reader는 항상 대상이고(공유 스토리지에 모든 커밋이 있다; sync 목록은 대기 사본의 개인 WAL에 관한 것) 대기 사본보다 우선한다: 대기 사본은 lease_time 안에 heartbeat한 reader가 없을 때만 승격한다. reader끼리는 만료 뒤 먼저 요청한 것이 된다 (같은 WAL을 복구한다).
  reader는 시작부터(붙기 전, 스냅샷 전에도) heartbeat한다: 승격은 reader 상태를 쓰지 않는다. writer의 정상 종료(resign, r26)도 동기 대기 사본처럼 reader에게 바로 넘긴다.
  공유 스토리지 자체가 고장인데 reader가 살아 있으면 reader가 먼저 승격되어 실패하고, 그 reader의 lease도 만료된 뒤 대기 사본이 승격된다. 이를 위해 witness는 reader 승격을 지나서도 옛 leader의 sync 목록을 reader의 첫 갱신까지 유지하고, reader는 무엇이든 쓰기 전에 그 갱신을 보낸다: 갱신하지 못한 reader는 대기 사본에 없는 커밋을 만들지 않았다.
- 승격되는 reader: 쓰기 전에 갱신으로 지시를 확인한다 (실패하면 프로세스를 끝낸다; witness가 그 reader나 다른 후보에게 다시 지시한다). 그다음 lease 갱신 스레드를 시작하고, 세션과 리스너를 닫고, reader로서 가진 설정으로 writer 기동을 실행한다. 그래서 공유 스토리지 클러스터의 모든 노드는 자기 설정 파일에 writer 설정(max_wal_senders, replication_port)을 갖는다.
  reader의 세션은 끊긴다 (PolarDB는 유지한다; 여기서는 프로세스가 다시 시작하는 것과 같다).
- 새 writer 찾기: primary_address는 주소 목록을 받는다. reader와 대기 사본은 주소를 차례로 시도한다 (libpq 다중 호스트 연결 문자열; witness에 주소 등록 없음). 매 시도는 마지막으로 쓴 주소의 다음부터 시작해, 접속은 받지만 writer가 아닌 노드가 다른 주소를 가리지 않게 한다.
  writer의 epoch는 모든 Keepalive에 실린다. reader는 keepalive마다, 그리고 붙어 있는 동안 10ms마다 자기 WAL에서 본 최신 epoch와 비교해 더 오래된 writer를 떠난다. 대기 사본은 보지 않는다 (WAL을 저장소가 아니라 연결에서 받는다).
  한계: 새 EPOCH 레코드를 아직 읽지 않은 reader는 깨어난 옛 writer에 붙을 수 있다. 그 reader의 첫 보고가 옛 writer에게 running-xacts를 기록하게 하고, 그 쓰기가 옛 writer를 abort시킨다.
- 옛 writer: writer로 다시 기동하면 witness가 거절한다 (다른 leader). `--role reader`로 다시 합류한다.

[백업]
- 복제본은 백업이 아니다. 논리적 오류(DROP TABLE 등) 대응을 위해 백업 + WAL 아카이브 기반 PITR을 제공한다.
- 백업은 복원 테스트로 검증한다.

[WAL 스트리밍 복제] (r19, 15단계 async)
- 채널: 운영 노드의 별도 복제 포트에서 받는다. 프레임은 `tag u8, 길이 u32(big endian), payload`. 연결 직후 HMAC-SHA256 상호 인증(r16)을 마친 뒤에만 다른 메시지를 주고받는다.
  근거: PG는 클라이언트 프로토콜 안에서(replication 파라미터 + CopyBoth) 스트리밍하지만, 여기서는 클라이언트 인증(trust)과 노드 간 인증(HMAC)이 달라 채널을 나눈다.
- 메시지: Hello/Auth/AuthOk(인증), Start{timeline, lsn, name}(대기 사본 → 운영), Wal{start, 바이트}, Keepalive{flushed}(운영 → 대기 사본, 유휴 시), Feedback{flushed, replayed}(대기 사본 → 운영), Error(어느 쪽이든, 이후 연결 종료).
- 대기 사본의 WAL은 운영 노드 WAL의 바이트 복사본이다: sender는 flush된 WAL을 저장된 그대로(세그먼트를 넘지 않는 덩어리로) 보내고, 대기 사본은 자기 WAL 끝에 이어 붙인다. 레코드 경계와 무관하다 (PG와 같음).
- sender: 접속마다 스레드 하나(전송)와 피드백 읽기 스레드 하나. 주소 검사(loopback은 항상, 그 밖은 allowed_standbys) → max_wal_senders 검사 → 인증 → Start 검사(timeline이 운영 노드와 같아야 함, 시작 LSN ≤ flush 위치, 시작 세그먼트가 남아 있어야 함; 아니면 Error와 PG 문구).
  timeline이 다른 대기 사본은 [전환과 timeline](r22)을 따른다.
- 세그먼트 보존: 연결된 동안만 대기 사본이 마지막으로 보고한 flush 위치의 세그먼트부터 지우지 않는다 (sender별 hold). 연결이 끊기면 해제한다.
  근거: PG의 복제 슬롯처럼 끊긴 대기 사본을 위해 보존하면 그 대기 사본이 돌아오지 않을 때 운영 노드 디스크가 찬다. 뒤처진 대기 사본은 아카이브에서 따라잡거나 새 베이스 백업으로 다시 만든다 (PG의 슬롯 없는 스트리밍과 같음).
- 유휴 시 keepalive를 보내고 대기 사본은 매번 피드백으로 답한다. wal_sender_timeout 동안 피드백이 없으면 연결을 끊는다 (0이면 끄기).
- 설정(운영 노드): max_wal_senders(기본 0, 0이면 복제 끔), replication_port(기본 5433; 주소는 listen_addresses), replication_secret_file(데이터 디렉토리 기준 경로, max_wal_senders > 0이면 필수), allowed_standbys(쉼표로 구분한 IP 또는 CIDR), wal_sender_timeout(기본 60s, 0이면 끔).
- 비밀 파일: 끝의 줄바꿈은 무시하고 16바이트 이상이어야 한다. 그룹이나 다른 사용자에게 권한이 있으면 기동을 거부한다 (PG가 SSL 키 파일 권한을 검사하는 것과 같음).
  근거: 비밀값을 tidemark.conf에 두면 베이스 백업과 설정 복사에 따라 퍼지고, 설정 파일은 보통 권한 관리가 느슨하다.
- keepalive 간격은 wal_sender_timeout의 절반 (0이면 10초). 대기 사본은 keepalive마다 답하므로 한 번 유실돼도 끊기지 않는다 (PG와 같음).
- 대기 사본 모드: 베이스 백업에 복구 요청 종류 Standby를 기록해 만든다. 이 요청이 있으면 일반 기동은 거부되고(대기 사본 모드로만 기동), 재시작해도 대기 사본으로 돌아온다. 승격(16단계)이 요청을 지운다.
  근거: PG의 standby.signal 파일과 같은 역할이지만, r16과 같은 이유로 control 파일에 둔다 (상태 전환이 control 파일 한 번의 쓰기로 원자적). 대기 사본을 실수로 일반 기동해 새 timeline으로 갈라지는 일을 막는다.
- 대기 사본은 로컬 WAL을 재생한 뒤 그 끝에서 WAL을 열고(수신기가 이어 붙임), 재생 스레드가 flush된 끝을 레코드 단위로 따라간다. 스스로 WAL을 쓰지 않고 운영 노드의 timeline에 머문다.
  페이지를 디스크에 쓰기 직전에 control 파일의 일관 지점(backup_end, PG minRecoveryPoint)을 재생 위치까지 올린다 (아카이브 복구와 같은 규칙). 재생 코드는 기동 복구와 공유한다.
- restartpoint(PG CreateRestartPoint): 체크포인트 레코드를 재생한 뒤 마지막 restartpoint로부터 checkpoint_timeout이 지났으면, 그리고 정상 정지할 때, 재생한 페이지를 모두 쓰고(일관 지점 규칙) → control 파일의 checkpoint/redo를 그 레코드로 옮기고 → redo 이전 세그먼트를 지운다. 재시작은 거기서부터 재생한다.
  페이지 쓰기는 재생 스레드가 직접 한다 (PG는 checkpointer가 따로 한다). 단순한 대신 그동안 재생이 멈춘다 (한계).
- 종료: 종료 체크포인트 뒤에 sender를 멈춘다. 각 sender는 남은 WAL을 보내고 대기 사본이 그 끝까지 flush했다고 보고하기를 최대 5초 기다린 뒤 끊는다 (PG walsender가 종료 체크포인트를 보낸 뒤 응답을 기다리는 것과 같음).
- 대기 사본 만들기와 기동(r20): `tidemark restore ... --standby`는 백업을 복사하고 복구 요청 Standby(아카이브 경로 포함 가능, 목표 없음)만 기록한다. `tidemark server`는 control 파일에 그 요청이 있으면 대기 사본으로 기동한다: Standby 재생 → WAL 수신기 → 클라이언트 포트.
  재생 실패 시 서버를 멈추고 오류로 종료한다 (PG startup 프로세스 실패와 같음). 정지 시 수신기를 먼저 멈춘 뒤 마지막 restartpoint를 만든다.
- 대기 사본의 클라이언트 접속(r20): 클라이언트 포트는 열되 startup 메시지 뒤 FATAL 57P03 "the database system is not accepting connections"(DETAIL "Hot standby mode is disabled.")로 거절한다.
  근거: PG의 hot_standby = off와 같은 동작이라 클라이언트와 모니터링 도구(pg_isready는 "rejecting")가 대기 사본을 구분할 수 있다. 읽기 질의(hot standby)는 3단계의 running-xacts와 스냅샷(21단계) 이후의 일이다.
- 대기 사본 설정(r20): primary_address(`host:port`, 운영 노드의 복제 포트; PG primary_conninfo를 주소로 줄인 것), replication_secret_file(운영 노드와 같은 비밀), wal_receiver_timeout(기본 60s, 0이면 끔), wal_retrieve_retry_interval(기본 5s), cluster_name(시작 요청의 이름, 없으면 walreceiver — PG와 같음). 대기 사본에서 archive_mode와 max_wal_senders는 무시하고 로그만 남긴다 (대기 사본 아카이브는 이후, 연쇄 복제는 범위 밖). restartpoint 간격은 checkpoint_timeout.
- pg_stat_replication(r21, 운영 노드): 연결된 대기 사본마다 한 행. 컬럼 pid(sender 번호; PG의 walsender 프로세스 pid 자리), application_name(시작 요청의 이름), client_addr, client_port, state(시작 요청 전 'startup', 이후 'streaming'), sent_lsn, write_lsn, flush_lsn, replay_lsn, sync_state('async').
  LSN 컬럼은 pg_lsn이 없어 text(`X/Y`, pg_current_wal_lsn()과 같은 형식)이고 'startup'에서는 NULL이다. write_lsn은 flush_lsn과 같다 (수신기가 append와 flush를 함께 보고). sender는 pg_stat_activity에 보이지 않는다(PG는 보임). sender가 없는 서버(대기 사본 포함)에서는 빈 뷰.
- 뒤처진 대기 사본(r21): 실행 중인 대기 사본은 운영 노드가 "already been removed"로 거절해도 아카이브로 출처를 바꾸지 않고 wal_retrieve_retry_interval마다 재접속한다(로그는 오류가 바뀔 때 한 번). 아카이브 경로가 있으면 대기 사본을 재시작해 기동 재생이 아카이브에서 따라잡게 한다. 없으면 새 베이스 백업으로 다시 만든다. 대기 사본 쪽 아카이브는 이후 단계로 미룬다(r20).
  근거: PG startup 프로세스는 스트리밍과 restore_command를 번갈아 시도하지만, 수신기가 이어 붙이는 로컬 WAL 끝과 아카이브에서 복원한 세그먼트를 맞추는 상태 기계가 필요하다. 15단계 범위에서는 재시작으로 같은 결과를 얻는다.

[전환과 timeline] (r22, 16단계)
- timeline history 파일: PG와 같은 `TTTTTTTT.history` 텍스트. 한 줄에 `부모 timeline<TAB>분기 LSN(X/Y)<TAB>이유`, 조상 전체를 오래된 순으로 담는다. timeline 1에는 없다.
  새 timeline이 생길 때마다(승격, 백업에서의 복구 분기) 데이터 디렉토리(FileKey::History)에 만들고, 그 뒤에 control 파일에 새 timeline을 기록한다.
  archiver는 history 파일을 세그먼트보다 먼저 아카이브한다 (이미 있으면 r17처럼 내용 비교). 베이스 백업은 현재 timeline의 history 파일을 포함한다.
- 새 timeline 번호: max(현재, 아카이브의 최대 timeline(세그먼트와 history), 로컬 history의 최대) + 1.
- history를 따라 읽기: 세그먼트 번호마다 history에서 그 세그먼트 시작 이전에 시작한(분기 세그먼트를 포함하는) 가장 새로운 timeline의 파일을 읽는다 (PG XLogFileReadAnyTLI). 복구 reader, sender의 WAL 읽기, 체크포인트의 세그먼트 삭제가 같은 규칙을 쓴다.
  분기 세그먼트는 새 timeline 쪽 파일이 분기 LSN까지 옛 내용을 복사해 갖고 있다.
- 복구 목표 timeline: `tidemark restore --target-timeline N|latest`(기본 latest, PG 12+와 같음). latest는 아카이브(와 로컬)의 history 중 백업의 timeline을 조상으로 갖고 그 timeline을 떠난 분기점이 백업의 체크포인트 뒤인 가장 새로운 timeline이다. 지정한 timeline이 그렇지 않으면 오류. 대기 사본도 기동 시 latest를 따른다.
- 승격: `tidemark promote -D <dir>`가 데이터 디렉토리에 `promote` 파일을 만들고, control 파일의 복구 요청이 사라질 때까지(승격 완료, r23) 최대 60초 기다린 뒤 새 timeline을 출력한다 (pg_ctl promote -w). 대기 사본이 아닌 클러스터에는 오류. 대기 사본은 100ms마다 그 파일을 확인한다.
  서버는 기동 시 남아 있던 promote 파일을 지운다 (PG와 같음, r23). 명령이 시간 초과로 끝나도 파일은 남기며 다음 기동이 지운다.
  근거(r23): 요청이 Standby에서 End로 바뀐 시점에는 control 파일의 timeline이 아직 옛 값이라 새 timeline을 출력할 수 없다.
  근거: pid 파일이 없어 신호를 보낼 대상이 없다. 파일은 PG의 promote 신호 파일과 같은 역할이다. 원격 승격 명령은 18단계(witness, r16 인증)에서.
- 승격 절차(같은 프로세스): 수신기 정지 → 로컬에 flush된 WAL 끝까지 재생 → restartpoint → control 파일의 복구 요청을 Standby에서 End(아카이브 경로 유지)로 한 번에 바꿈 → promote 파일 삭제 → 대기 사본 리스너 닫기 → 일반 기동 경로(아카이브 복구가 새 timeline, history, 종료 체크포인트로 요청 삭제) → 클라이언트 포트, sender, archiver(설정대로).
  근거: 기존 아카이브 복구를 그대로 써서 새 코드가 적고, 중간에 크래시해도 재기동이 End 요청으로 승격을 마친다. 대기 사본에서 무시하던 archive_mode, max_wal_senders는 승격 뒤 적용된다.
  End 요청의 목표 timeline은 현재 timeline으로 고정한다 (r23): latest로 두면 아카이브에 다른 노드가 만든 더 새로운 timeline이 있을 때 그쪽을 따라간다.
  재생 위치가 일관 지점(백업 끝) 전이면 승격을 거절한다 (r23): control 파일은 대기 사본 그대로 두고 프로세스는 오류로 종료하며, 재시작하면 대기 사본으로 이어진다. End로 바꾸면 이후 기동이 매번 일관 지점 오류로 실패한다.
- 새 timeline을 따라가는 대기 사본: sender는 Start의 timeline이 자기 history에 있고 시작 LSN이 그 timeline을 떠난 분기점 이하이면 History{timeline, 내용} 메시지를 보내고 연결을 닫는다 (r24; 대기 사본은 전환한 뒤 새 timeline으로 다시 접속한다). 아니면 Error("requested starting point X on timeline N is not in this server's history" 등 PG 문구).
  대기 사본은 History를 받으면 수신기와 재생을 멈추고, history 파일을 쓰고, 로컬 WAL 끝이 분기 세그먼트 안이면 그 끝까지를 새 timeline 세그먼트로 복사하고(r24; 더 앞 세그먼트에서 끝났으면 분기 세그먼트 전까지는 조상 timeline의 파일에 이어 쓴다 — history를 따라 읽는 쪽이 찾는 곳이고 PG walreceiver와 같음), control 파일의 timeline을 바꾼 뒤 같은 프로세스에서 대기 사본을 다시 기동한다.
  근거: 실행 중인 Wal의 timeline을 바꾸는 것보다 단순하다. 분기점을 넘은(갈라진) 대기 사본은 pg_rewind가 없으므로 새 베이스 백업으로 다시 만든다.
- 옛 운영 노드를 대기 사본으로: `tidemark make-standby -D <dir> [--archive <dir>]`는 정상 종료된 클러스터에만 복구 요청 Standby를 기록한다 (PG에서 standby.signal을 만드는 것). 계획된 전환(운영 노드 정상 종료 → 대기 사본 승격)에서는 sender가 종료 시 대기 사본의 flush를 기다리므로 옛 운영 노드의 WAL 끝이 분기점과 같아 위 규칙으로 따라붙는다.
- 범위 밖: 실행 중 primary_address 변경(재시작), pg_rewind, 자동 전환과 fencing(18단계).

[WAL 아카이브] (r16)
- 내장 archiver 스레드가 다 쓴 세그먼트(flush 위치가 세그먼트 끝을 지난 것)를 archive_dir에 같은 이름으로 복사한다: 임시 파일에 쓰고 fsync → rename → 디렉토리 fsync. 이미 같은 이름의 파일이 있으면 내용을 비교해 같으면 건너뛰고, 다르면 덮어쓰지 않고 오류(WARNING 로그, 같은 오류는 한 번만)로 남긴다. 그 세그먼트부터는 아카이브되지 않은 것으로 보아 로컬에 보존한다 (r17).
  근거: PG의 archive_command(셸 명령)는 학습용 범위에서 실패 처리와 보안 문제를 늘린다. 아카이브 형식은 세그먼트 파일 그대로라 이후 다른 저장소로 바꾸기 쉽다.
  근거(r17): 같은 백업을 아카이브 정보 없이 두 번 복원하면 둘 다 같은 timeline으로 갈라질 수 있다. 같은 아카이브에 쓰면 뒤 클러스터의 세그먼트가 조용히 빠진다 (PG는 archive_command가 덮어쓰기를 거부하도록 권장). 비교는 archiver가 기동 후 처음 보는 세그먼트에만 한다.
- 설정: archive_mode(off), archive_dir(''), archive_timeout(0 = 끔). archive_mode=on이면 archive_dir이 필수다.
- archive_mode=on이면 아카이브되지 않은 세그먼트는 체크포인트가 지우지 않는다 (기동 직후부터, archiver가 따라잡을 때까지). 아카이브 진행 위치는 저장하지 않고 기동 시 로컬 세그먼트를 다시 훑는다.
- 세그먼트 전환: SWITCH 레코드를 쓰고 다음 기록 위치를 다음 세그먼트 시작으로 옮긴다 (남은 부분은 생성 시 채운 0). 읽는 쪽은 SWITCH 다음을 다음 세그먼트 시작으로 본다.
  pg_switch_wal()로 직접, archive_timeout이 지났고 현재 세그먼트에 기록이 있으면 archiver가, archive_mode=on인 서버의 종료 시에도 한다.
- 지금은 운영 노드에서 아카이브한다. 대기 사본 쪽 아카이브(ha_and_backup_design)는 15단계 이후 같은 archiver를 대기 사본에서 돌리는 방식으로 한다.

[베이스 백업] (r16)
- SQL 함수 tidemark_base_backup(label)이 서버 쪽에서 backup_directory/label(새 디렉토리)에 백업을 쓴다. backup_directory가 비어 있으면 55000. label은 [A-Za-z0-9_.-]만. 트랜잭션 블록 안에서는 25001. 한 번에 하나.
  근거: 네트워크 백업(PG의 BASE_BACKUP 복제 명령)은 15단계의 노드 간 채널과 인증이 필요하다. trust 접속이 임의 경로에 쓰지 못하도록 설정된 디렉토리 아래로 한정한다 (PG의 --target=server, pg_write_server_files에 대응).
- 절차: 현재 위치 이후 세그먼트 삭제를 막음 → 체크포인트(redo = 백업 시작점) → 관계 파일을 페이지 단위로 복사(실행 중 쓰기와 겹쳐 찢어진 페이지는 redo 이후 첫 변경의 FPI로 복구) → WAL flush, 그 위치가 백업 끝 → 시작점~끝의 세그먼트 복사 → 시작 체크포인트를 가리키고 백업 끝 LSN을 담은 control 파일 → backup_label(사람이 읽는 정보) → tidemark.conf 복사.
  백업은 자체 완결이다: 필요한 WAL을 포함하므로 아카이브 없이 복원할 수 있다 (pg_basebackup -X fetch와 같음).
- 반환: label, start_lsn, end_lsn (LSN은 PG 형식 'X/Y').

[복원과 PITR] (r16)
- `tidemark restore -B <백업> -D <새 디렉토리> [--archive <dir>] [--target-lsn X/Y | --target-xid N | --target-time 'YYYY-MM-DD HH:MM:SS[.ffffff]'(UTC)]`: 백업을 복사하고 복구 요청(아카이브 경로, 목표)을 control 파일에 기록한 뒤 복구를 실행하고 정상 종료한다.
  복구 요청이 control 파일에 남아 있으면(복원 중 중단) `tidemark server`가 기동 시 이어서 한다.
  근거: 요청을 control 파일에 두면 "복구 완료 + 새 timeline 체크포인트 + 요청 삭제"가 control 파일 한 번의 쓰기로 원자적이다. PG의 recovery.signal은 파일 삭제와 control 갱신 사이의 창을 별도로 처리해야 한다.
- 아카이브 복구 중에는 각 세그먼트를 아카이브에 있으면 아카이브에서(로컬에 덮어써서), 없으면 로컬에서 읽는다 (PG도 restore_command를 먼저 쓴다).
- 목표: lsn은 그 위치 이전에 시작한 레코드까지, xid는 그 트랜잭션의 커밋/abort 레코드까지, 시각은 커밋 시각이 목표를 넘는 첫 커밋/abort 레코드 직전까지, 목표 없음은 읽을 수 있는 WAL 끝까지 재생한다 (PG recovery_target_inclusive=on). 목표에 닿지 못하고 WAL이 끝나면 오류(승격하지 않음).
- 백업 끝 LSN 전에 멈추면 일관된 상태가 아니므로 오류. 백업 끝은 control 파일에 있어 아카이브 없이 백업 디렉토리로 바로 기동해도 확인한다.
- 이 값은 PG의 minRecoveryPoint 역할도 한다: 아카이브 복구 중 페이지를 디스크에 쓰거나 파일을 지우기 직전에 재생 위치까지 올려 control 파일에 기록한다. 목표 미도달 등으로 실패한 복구 뒤 더 이른 목표로 재시도하면 오류가 난다 (데이터 파일이 이미 앞서 있으므로). 목표 검사는 재생한 페이지를 모두 쓰기 전에 한다.
- 백업에서의 복구가 끝나면 항상 새 timeline으로 갈라진다: max(현재, 아카이브에 있는 최대 timeline) + 1. 멈춘 위치가 든 세그먼트는 멈춘 위치까지 복사해 새 timeline 세그먼트를 만들고 이어 쓴다. 이전 timeline의 로컬 세그먼트는 분기 세그먼트부터 지운다(r22; 그 앞은 체크포인트가 지운다). 새 timeline의 history 파일을 만든다(r22).
  근거: 원본 서버와 복원본이 같은 아카이브에 같은 이름의 세그먼트를 쓰지 않게 한다.

[향후 연구 과제 - 지금 구현하지 않음]
- Oracle RAC 방식 Active-Active. 다만 이를 막지 않도록 1단계부터 다음을 지킨다:
  - 트랜잭션 ID 발급, 스냅샷 생성, 커밋 상태 조회는 trait으로 추상화 (지금은 로컬 구현 하나만).
  - LSN은 이후 전역 순서 체계로 확장 가능하게 설계.
  - 버퍼 매니저에 페이지 소유권/무효화 훅을 남긴다.
  - 과도한 일반화는 하지 않는다.
</ha_and_backup_design>

<open_questions>
아래 항목은 아직 결정되지 않았다. 해당 항목이 필요한 단계에 들어가기 전에 나에게 먼저 확인하고,
내 답에 대해 impact_review_protocol에 따라 검토하라. 확정되면 decisions로 옮긴다.

[답변했으나 검토 조건에 대한 확인 대기]
- pg_catalog 호환 범위. (답변: 기본)
  제안: "psql 접속 + 단순 쿼리 + JDBC/psycopg 접속 성공"을 1차 범위로, psql \d는 2차.
  내부 카탈로그는 자체 구조, pg_catalog는 그 위의 뷰.
  (타입 OID 고정은 r4에서 decisions로 이동)
- 관측성. (요청: 추천)
  제안: 로그 우선. tracing 크레이트로 1단계부터 구조화 로그(세션 ID, xid, LSN 필드).
  통계 뷰(pg_stat_activity, pg_stat_user_tables, pg_locks)는 12단계 통계 수집 시 함께 노출.
  (r14: pg_stat_user_tables는 12단계에서 decisions로 반영, pg_stat_activity와 pg_locks는 13단계)
  (r15: pg_stat_activity·pg_locks와 자체 stderr 로거는 13단계 decisions로 반영. tracing 크레이트 도입 여부는 미결로 남긴다)
- 복제/witness 채널의 인증. (답변: 추천 B) r16에서 decisions [인증과 접속]으로 이동.
- 목표 RPO/RTO. (답변: 추천 A) r24에서 decisions [복제 모드]로 이동.

[미결]
- 다중 서버 공유 스토리지 방식 (OCFS2, GFS2, 블록 디바이스 직접 관리 등)과 스토리지 레벨 fencing 방식: 추후. 실제 다중 서버 배포 전 결정 (r25; 18단계는 이 결정 없이 진행).
</open_questions>

<tasks>
각 단계는 테스트를 통과한 뒤 다음으로 넘어간다.

[1단계: 단일 노드 (single 설치 모드)]
1. 디스크 매니저 + 페이지 포맷 (slotted page, page LSN, 체크섬, Direct I/O 정렬, fencing 토큰을 받는 파일 접근 trait)
2. 버퍼 풀 (clock-sweep, PageGuard, flush 허용 훅)
3. Heap 파일 + 튜플 포맷 (64비트 xmin/xmax, null bitmap, hint bit, 가변 길이 타입, 데이터 타입 직렬화)
4. B+Tree 인덱스 (Lehman-Yao right-link + high key, split, merge 없음)
5. WAL + 체크포인트 + 백그라운드 writer + 크래시 복구 (redo 우선, full page write, hint bit FPI, kill -9 테스트 통과)
6. 트랜잭션 + MVCC + 스냅샷 (Read Committed, Snapshot Isolation, trait 추상화, 통합 lock manager, deadlock 검출, lock_timeout)
7. 수동 VACUUM (heap + 인덱스 + 빈 B+Tree 페이지 삭제)
8. 카탈로그 (시스템 테이블)
9. SQL 계층: 바인더 → 플래너 → 실행기 (seq scan, index scan, nested loop/hash join, 집계)
10. 제약조건: NOT NULL, CHECK, PK, UNIQUE
11. 행 단위 잠금 테이블(키 값 기반, 상한) + FOREIGN KEY (NO ACTION / RESTRICT)
12. 테이블별 통계 수집 + autovacuum
13. 서버: 동기 프로토콜 루프(pgwire 코덱) + 세션 관리 + trust 인증 + 접속 허용 목록

[2단계: 복제와 백업 (ha 설치 모드)]
14. WAL 아카이브 + 백업 + PITR
15. WAL 전송 + 대기 사본 재생 (async)
16. 수동 전환 + timeline
17. sync / sync_strict 모드
18. epoch + lease fencing (모든 공유 스토리지 쓰기), failpoint 기반 fencing 테스트, witness 기반 자동 전환

[3단계: 공유 스토리지 다중 reader (ha 설치 모드)]
19. reader 노드: WAL 수신 + 페이지별 WAL 인덱스 + 지연 재생
20. writer의 flush 제약 + reader 지연 한도 관리
21. running-xacts 기록과 reader 스냅샷, xmin 피드백
22. writer 장애 시 reader 승격 (fencing 적용)

[로드맵 이후]
23. NUMERIC (base-10000, PG 18과 같은 연산 규칙, NUMERIC(p,s), 인덱스 키, sum/avg의 numeric 결과)
24. 묵시적 트랜잭션 (simple query 메시지, extended의 Sync 단위)
25. SCRAM-SHA-256 인증 + 사용자 카탈로그 + 접속 규칙
26. 카탈로그 조회 뷰(자체 이름) + SHOW TABLES / DESCRIBE
27. 문장 취소(CancelRequest) + statement_timeout
28. 패키징 (정적 바이너리, Makefile의 make / make install)
29. 비교 벤치마크 (같은 하드웨어에서 PG 등과 처리량, 복구 시간, 전환 RTO)
</tasks>

<rust_guidelines>
- unsafe는 버퍼 풀처럼 꼭 필요한 곳에만 쓰고 안전한 API로 감싼다. unsafe 블록마다 SAFETY 주석을 단다.
- 에러는 thiserror로 타입을 정의하고, 라이브러리 코드에서 unwrap/expect로 패닉내지 않는다.
- 모듈 경계: storage / buffer / access(heap, btree) / wal / txn / lock / catalog / sql / constraint / vacuum / stats / server / replication / backup / cluster(fencing, witness).
</rust_guidelines>

<how_to_work_with_me>
- 새 모듈을 구현하기 전에 설계(자료구조, 레이아웃, 핵심 트레이드오프)를 먼저 짧게 설명하고 내 동의를 받은 뒤 코드를 작성한다.
- PostgreSQL이나 Oracle의 해당 구현과 비교해 설명하고, 다르게 가는 경우 이유를 밝힌다.
- 컴파일되고 테스트 가능한 작은 단위로 진행한다.
- 답변은 한국어로, 코드 식별자와 주석은 영어로 작성한다.
</how_to_work_with_me>
