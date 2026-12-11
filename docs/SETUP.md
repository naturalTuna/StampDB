# 작업 환경과 재개 방법

새 VM에서 이 저장소를 받아 작업을 이어가기 위한 문서다.

## 기준 환경 (지금까지 개발한 VM)

| 항목 | 값 |
|---|---|
| OS | Red Hat Enterprise Linux 9.8 (EL9 계열, DESIGN의 대상 환경) |
| 커널 | 5.14.0 (x86_64) |
| 파일시스템 | XFS (작업 디렉터리와 `target/`이 XFS 위에 있음) |
| Rust | rustc / cargo 1.100.0 (rustup, stable), edition 2024 |
| 리소스 | 4 vCPU, 메모리 약 3.5GB |

## 새 VM 준비

1. EL9 계열(Rocky/Alma/RHEL 9) x86_64를 권장한다. 다른 리눅스도 되지만 아래 조건은 필요하다.
   - 작업 디렉터리와 `target/`이 **O_DIRECT를 지원하는 파일시스템**(XFS, ext4)이어야 한다. tmpfs는 안 된다.
   - 데이터 디렉터리가 있는 디바이스의 논리 블록 크기를 sysfs(`/sys/dev/block/<maj>:<min>/queue/logical_block_size`)에서 읽을 수 있어야 하고, 4096 이하여야 한다. 컨테이너나 NFS에서는 기동이 거부된다 (DESIGN r3).
2. 빌드 도구: `sudo dnf install -y git gcc` (링커용 C 컴파일러).
3. Rust: https://rustup.rs 의 설치 스크립트로 rustup을 설치한 뒤 `rustup toolchain install stable` 실행.
   `Cargo.toml`의 `rust-version`보다 낮은 툴체인이면 빌드가 거부된다.
   rustfmt와 clippy가 필요하다: `rustup component add rustfmt clippy`.
   정적 바이너리(`make`)에는 musl 타깃이 필요하다: `rustup target add x86_64-unknown-linux-musl`. musl-gcc는 필요 없다(호스트 gcc를 쓴다).
4. 저장소 받기: `git clone <저장소 URL> ~/work/tidemark && cd ~/work/tidemark`

## 확인 (작업 완료 조건과 같은 4개 명령)

```sh
cargo build
cargo test
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

- `cargo test`에는 실제 O_DIRECT 파일 I/O 테스트와 kill -9 테스트(`tests/crash.rs`, 자기 자신을 작업 모드로 다시 실행해 SIGKILL)가 들어 있다. 이 테스트들은 `target/tmp` 아래에 임시 디렉터리를 만든다.
- 처음 실행할 때 crates.io에서 의존성을 내려받는다 (인터넷 필요).
- `make check`도 같은 네 명령을 실행한다.

## 빌드와 설치 (패키징, 28번)

```sh
make                      # 정적 바이너리 target/x86_64-unknown-linux-musl/release/tidemark (공유 라이브러리 없음)
sudo make install         # /usr/local/bin/tidemark, /usr/local/share/tidemark/tidemark.service, 문서
make native               # 호스트 glibc에 동적 링크한 target/release/tidemark (벤치마크용)
sudo make install-native  # 그것을 설치
make dist                 # target/dist/tidemark-<버전>-x86_64-unknown-linux-musl.tar.gz
sudo make uninstall
```

- `PREFIX`(기본 /usr/local)와 `DESTDIR`(패키지 빌드용 스테이징 루트)를 받는다: `make install PREFIX=/opt/tidemark`.
- `make install`은 cargo를 부르지 않는다: 사용자로 `make`한 뒤 root로 설치한다. 바이너리는 strip해서 설치한다.
- 정적 바이너리는 어느 x86_64 리눅스에서나 돈다(glibc 버전 무관). 대신 musl의 malloc을 쓰므로 할당이 많고 스레드가 많은 부하에서는 `make native`보다 느릴 수 있다. 성능 비교(29번)는 native로 한다.
- systemd: `share/tidemark/tidemark.service`의 주석대로 `tidemark` 시스템 사용자와 `/var/lib/tidemark`를 만들고 initdb한 뒤 `/etc/systemd/system`에 복사해 `systemctl enable --now tidemark`. SIGTERM으로 정상 종료(체크포인트)하고, 로그는 stderr(journald)로 간다. access.conf는 파일을 고치면 바로 반영되므로 reload가 없다.

## sqllogictest 기대값 생성용 PostgreSQL (DESIGN r11)

`tests/slt/*.slt`의 query 결과는 C locale PostgreSQL이 만든 값이다. `cargo test`는 저장된 기대값으로만 비교하므로 PostgreSQL이 없어도 된다. 테스트 파일을 추가하거나 고칠 때만 아래 환경이 필요하다.

sudo 없이 홈 디렉터리에 소스 빌드한다 (RHEL 9 기준, 이 VM에서 쓴 방법):

```sh
# bison/flex/m4가 없으면 GNU 소스로 ~/pgsrc/local에 설치
#   m4-1.4.19, bison-3.8.2, flex-2.6.4: ./configure --prefix=$HOME/pgsrc/local && make && make install
# 빌드 스크립트가 쓰는 Perl 모듈(FindBin, File::Compare, File::Copy, File::Find, Tie::File, Time::HiRes)이
# 없으면 `dnf download perl-FindBin ...` 후 rpm2cpio로 ~/pgsrc/perlrpm에 풀고 PERL5LIB로 지정
export PATH=$HOME/pgsrc/local/bin:$PATH
export PERL5LIB=$HOME/pgsrc/perlrpm/usr/share/perl5:$HOME/pgsrc/perlrpm/usr/lib64/perl5/vendor_perl
cd ~/pgsrc/postgresql-18.3
./configure --prefix=$HOME/pg18 --without-readline --without-zlib --without-icu --without-zstd --without-lz4
make -j4 && make install

# C locale 클러스터, 유닉스 소켓만 (TCP 수신 없음)
~/pg18/bin/initdb -D ~/pgdata --locale=C -E UTF8 -A trust -U postgres
~/pg18/bin/pg_ctl -D ~/pgdata -o "-p 54321 -k /tmp -c listen_addresses=''" -l ~/pgsrc/pg.log start
```

기대값 다시 만들기 (각 파일을 새 데이터베이스에서 psql로 실행해 query 결과를 덮어쓰고, statement ok/error가 PostgreSQL과 같은지 확인한다):

```sh
TIDEMARK_PSQL=$HOME/pg18/bin/psql PGHOST=/tmp PGPORT=54321 PGUSER=postgres \
  cargo test --test sqllogic -- --ignored complete_with_postgres
```

## 서버 실행 (DESIGN r15)

```sh
cargo build --release
./target/release/tidemark initdb -D ~/tidemarkdata          # 클러스터, 기본 tidemark.conf와 access.conf 생성
./target/release/tidemark server -D ~/tidemarkdata -c port=55432
~/pg18/bin/psql -h 127.0.0.1 -p 55432 -U $USER -d tidemark  # 아무 psql/libpq 클라이언트 (loopback은 trust)

# 비밀번호 인증으로 시작하려면 (loopback도 SCRAM-SHA-256)
echo 'my-secret' > ~/pw
./target/release/tidemark initdb -D ~/tidemarkdata -U admin --pwfile ~/pw --auth scram-sha-256
```

- 데이터 디렉터리도 O_DIRECT가 되는 파일시스템이어야 한다 (/tmp가 tmpfs면 안 된다).
- 설정은 `<dir>/tidemark.conf`(PG 형식)와 `-c 이름=값`. 외부 접속은 `listen_addresses`와 `<dir>/access.conf` 규칙이 함께 허용해야 된다.
- 사용자: initdb의 `-U`(기본 $USER)가 부트스트랩 superuser, `--pwfile`의 첫 줄이 그 비밀번호(SCRAM verifier로 저장). 나머지는 SQL로 `CREATE USER bob PASSWORD '...'`, `ALTER ROLE bob SUPERUSER`, `DROP ROLE bob` (superuser만). 테이블 권한(GRANT)은 없다: 로그인한 사용자는 모든 테이블을 쓸 수 있다.
- `access.conf`: 한 줄에 `<사용자|all> <IP|CIDR|loopback|all> <trust|scram-sha-256|reject>`, 위에서부터 첫 일치. 기본은 `all loopback trust`, `all all scram-sha-256`. 파일을 고치면 다음 접속부터 반영된다(재시작·reload 없음; 틀린 새 버전은 서버 로그에 남기고 이전 규칙 유지).
- 25번 이전에 만든 데이터 디렉터리는 sys_user가 없어 기동할 수 없다: initdb를 다시 한다. 예전 `allowed_clients` 설정이 tidemark.conf에 있으면 지운다(알 수 없는 설정으로 기동 오류).
- 스키마 조회: `SHOW TABLES;`, `DESCRIBE t;`(또는 `DESC t`, `SHOW COLUMNS FROM t`), 뷰 `tm_tables`, `tm_columns`, `tm_indexes`, `tm_constraints`, `tm_users`. psql의 `\d` 계열은 pg_catalog가 없어 동작하지 않는다.
- 문장 취소: psql에서 Ctrl+C(클라이언트의 CancelRequest), 또는 다른 세션에서 `SELECT pg_cancel_backend(<pid>);`(pid는 `pg_stat_activity`; superuser는 모든 세션, 그 밖은 자기 사용자의 세션만). 실행 중인 문장은 57014로 끝나고 블록은 실패 상태가 된다. 인자는 정수 리터럴만 받는다(`... FROM pg_stat_activity` 형태는 아직 없음).
- `statement_timeout`: `SET statement_timeout = '30s';` 또는 tidemark.conf의 `statement_timeout = 30s`(기본 0 = 없음). 문장마다 적용된다(한 메시지의 여러 문장도 각각). 테스트나 확인에는 `SELECT pg_sleep(5);`.
- 종료는 Ctrl+C 또는 `kill -TERM <pid>` (세션에 57P01을 보내고 체크포인트 후 종료).
- 아래 절들의 `tidemark_base_backup()`·`pg_switch_wal()`은 superuser만 부를 수 있고, 다른 호스트에서 붙는 psql은 기본 규칙(`all all scram-sha-256`)에 따라 비밀번호가 있는 사용자여야 한다.
- 실제 psql로 서버를 확인하는 테스트 (SCRAM 로그인, 사용자 생성·권한, SHOW TABLES/DESCRIBE, Ctrl+C 취소 포함): `TIDEMARK_PSQL=$HOME/pg18/bin/psql cargo test --test psql -- --ignored`.

## WAL 아카이브, 베이스 백업, 시점 복구 (DESIGN r16, r17)

`tidemark.conf`(또는 `-c`)에 설정한다. 상대 경로는 데이터 디렉터리 기준이다.

```
archive_mode = on                  # 다 쓴 WAL 세그먼트를 archive_dir로 복사 (기본 off)
archive_dir = '/backup/arch'       # archive_mode = on이면 필수
archive_timeout = 60s              # 기록이 있는 세그먼트를 이 시간마다 강제 전환 (0 = 끔)
backup_directory = '/backup/base'  # tidemark_base_backup()이 쓰는 곳 (비어 있으면 백업 불가, 55000)
```

백업과 현재 위치 (psql에서, 트랜잭션 블록 밖):

```sql
SELECT * FROM tidemark_base_backup('nightly');   -- label | start_lsn | end_lsn, backup_directory/nightly에 생성
SELECT pg_current_wal_lsn();                     -- 복구 목표로 쓸 LSN (text, X/Y)
SELECT pg_switch_wal();                          -- 현재 세그먼트를 끝내 바로 아카이브되게 함
```

- 백업은 자체 완결이다 (필요한 WAL 포함). 데이터 파일, `wal/`, `control`, `tidemark.conf`, `backup_label`이 들어 있고, `backup_label`이 있어야 완성된 백업이다.
- 서버가 종료될 때 archive_mode = on이면 마지막 세그먼트를 전환해 아카이브한다. 아카이브되지 않은 WAL은 체크포인트가 지우지 않는다.
- 아카이브에 같은 이름의 다른 세그먼트가 있으면 덮어쓰지 않고 `archiver: ... the archive has a different file with this name` WARNING을 남기고 WAL을 로컬에 보존한다 (두 클러스터가 같은 timeline으로 한 아카이브에 쓰는 경우, r17). 이때는 이 클러스터용으로 다른 archive_dir을 지정한다.

복원 (새 디렉터리로, 서버는 실행하지 않은 상태에서):

```sh
# LSN까지 (그 위치 이전에 시작한 레코드까지 재생)
./target/release/tidemark restore -B /backup/base/nightly -D ~/restored --archive /backup/arch --target-lsn 0/3A2F10
# 트랜잭션까지 (그 커밋/abort 포함) 또는 시각까지 (UTC, 그 시각 이후 첫 커밋 직전까지)
./target/release/tidemark restore -B ... -D ... --archive /backup/arch --target-xid 1234
./target/release/tidemark restore -B ... -D ... --archive /backup/arch --target-time '2026-11-30 09:00:00'
# 목표 없음: 아카이브 끝까지. --archive도 없으면 백업 시점 상태
# timeline: 기본은 latest(아카이브에서 백업의 timeline을 이어받은 가장 새 timeline), 번호로 고정 가능
./target/release/tidemark restore -B ... -D ... --archive /backup/arch --target-timeline 1
./target/release/tidemark restore -B /backup/base/nightly -D ~/restored
./target/release/tidemark server -D ~/restored -c port=55433
```

- 끝나면 `restore complete: recovery stopped at X/Y, the cluster continues on timeline N`을 출력한다. 복원된 클러스터는 항상 새 timeline으로 갈라진다 (아카이브에 있는 최대 timeline + 1).
- 대상 디렉터리는 없거나 비어 있어야 한다. 목표에 닿지 못하거나 백업 끝보다 앞에서 멈추면 실패한다. 이때 복구 요청이 control 파일에 남아 `tidemark server`도 같은 오류로 기동을 거부한다. 다른 목표로 하려면 새 디렉터리에 다시 복원한다.
- 새 timeline마다 `TTTTTTTT.history` 파일이 `wal/`과 아카이브에 생긴다 (분기한 timeline과 LSN, DESIGN r22). 복구는 이를 따라 timeline을 넘어간다: 장애 전 백업으로 승격 뒤의 시점까지 갈 수 있다.
- 원본 서버와 같은 아카이브를 쓰려면 복원 시 `--archive`를 주어 timeline이 겹치지 않게 한다.

## 대기 사본 (스트리밍 복제, async; DESIGN r19, r20, r21)

공유 비밀 파일을 두 노드에 같은 내용으로 둔다 (16바이트 이상, 권한 0600; 그룹/기타 권한이 있으면 기동 거부).

```sh
head -c 32 /dev/urandom | base64 > /etc/tidemark/repl.secret && chmod 600 /etc/tidemark/repl.secret
```

운영 노드 `tidemark.conf`:

```
max_wal_senders = 2                         # 0이면 복제 끔 (기본)
replication_port = 5433                     # 주소는 listen_addresses
replication_secret_file = '/etc/tidemark/repl.secret'
allowed_standbys = '10.0.0.12'              # loopback은 항상 허용, 그 밖은 IP/CIDR 목록
wal_sender_timeout = 60s
backup_directory = '/backup/base'
```

대기 사본 만들기 (운영 노드의 베이스 백업에서):

```sh
psql -h primary -c "SELECT * FROM tidemark_base_backup('sb1')"
./target/release/tidemark restore -B /backup/base/sb1 -D ~/standby --standby [--archive /backup/arch]
```

대기 사본 `tidemark.conf` (백업에서 복사된 운영 노드 설정을 고친다):

```
primary_address = 'primary:5433'            # 운영 노드의 복제 포트
replication_secret_file = '/etc/tidemark/repl.secret'
cluster_name = 's1'                         # 운영 노드의 pg_stat_replication.application_name
wal_receiver_timeout = 60s
wal_retrieve_retry_interval = 5s
checkpoint_timeout = 5min                   # restartpoint 간격
```

```sh
./target/release/tidemark server -D ~/standby -c port=55434
```

- 기동 로그에 `consistent recovery state reached`가 나오면 백업 끝까지 재생한 것이다. 클라이언트 접속은 FATAL 57P03 "Hot standby mode is disabled."로 거절한다 (pg_isready는 rejecting).
- 운영 노드에서 상태 확인: `SELECT application_name, state, sent_lsn, flush_lsn, replay_lsn, pg_current_wal_lsn() FROM pg_stat_replication;` (LSN은 text).
- 재시작해도 대기 사본으로 돌아온다 (control 파일의 복구 요청 Standby). 운영 노드가 재시작하면 수신기가 wal_retrieve_retry_interval마다 재접속한다.
- 운영 노드는 연결된 대기 사본에 필요한 세그먼트만 보존한다 (슬롯 없음). 대기 사본이 오래 끊겨 `requested WAL segment ... has already been removed`가 로그에 남으면, `--archive`로 만든 대기 사본은 재시작해 아카이브에서 따라잡게 하고, 아니면 새 베이스 백업으로 다시 만든다.
- 대기 사본에서 archive_mode와 max_wal_senders는 무시된다 (로그만). 승격하면 적용된다 (아래 전환).

## 복제 모드 (DESIGN r24)

운영 노드의 `tidemark.conf`:

```
replication_mode = sync      # async | sync(기본) | sync_strict
sync_timeout = 10s           # sync에서 커밋이 이만큼 기다리면 async로 강등
```

- sync: 따라잡은 대기 사본이 있으면 커밋이 그 대기 사본의 WAL flush를 기다린다. 대기 사본이 없거나 끊기면 기다리지 않는다(로그 `replication is degraded to async until a standby catches up`). 대기 사본이 다시 따라잡으면 `standby "s1" has caught up; commits wait for its flush` 로그와 함께 복귀한다.
- sync_strict: 대기 사본이 받을 때까지 커밋이 끝나지 않는다(max_wal_senders > 0 필수). 대기 사본 없이 기동하면 첫 커밋부터 기다린다. 서버를 종료하거나 그 문장을 취소(Ctrl+C, pg_cancel_backend)하거나 statement_timeout이 지나면 기다리던 커밋은 `canceling wait for synchronous replication` WARNING과 함께 풀리고 로컬에는 커밋되어 있다(대기 사본에는 아직 없을 수 있다).
- 상태 확인: `SELECT application_name, sync_state FROM pg_stat_replication;` — 커밋이 기다리는 대상이면 'sync', 따라잡는 중이거나 강등 뒤면 'async'.
- max_wal_senders = 0이면 replication_mode는 무시된다(sync_strict는 기동 거부). 대기 사본에서는 승격한 뒤부터 적용된다.

## 수동 전환과 timeline (DESIGN r22, r23)

두 노드 모두 `tidemark.conf`에 양쪽 역할의 설정을 둔다: 운영 노드용(max_wal_senders, replication_port, archive_mode)과 대기 사본용(primary_address = 상대 노드). 대기 사본은 앞의 것을, 운영 노드는 뒤의 것을 무시한다.

계획된 전환 (A가 운영 노드, B가 대기 사본):

```sh
kill -TERM <A의 pid>                                  # 종료 체크포인트까지 B가 받을 때를 기다린다
./target/release/tidemark promote -D ~/standby       # B: 새 timeline 출력 (최대 60초 대기)
./target/release/tidemark make-standby -D ~/data [--archive /backup/arch]   # A: 대기 사본으로
./target/release/tidemark server -D ~/data           # A가 B를 따라간다
```

- A의 종료 로그에 `had not flushed`가 있으면 B가 WAL 일부를 받지 못한 것이다. 그대로 승격하면 A는 갈라져 따라붙지 못한다.
- `promote`는 대기 사본이 실행 중이어야 한다 (데이터 디렉토리의 `promote` 파일을 100ms마다 확인). 같은 프로세스가 `received promote request` → `archive recovery complete: ... new timeline N` → `ready to accept connections` 순으로 운영 노드가 된다.
- `make-standby`는 정상 종료된 클러스터만 받는다. 실행 중이거나 크래시한 클러스터는 `was not shut down cleanly`로 거절한다.
- A는 기동하면 옛 timeline으로 접속하고, B가 history를 보내면 `the primary at ... is on timeline N; switching from timeline M` → `restarting standby mode on timeline N` 로그를 남기고 같은 프로세스에서 새 timeline으로 다시 기동한다. 다른 대기 사본들도 primary_address가 새 운영 노드를 가리키면(설정을 바꾸고 재시작) 같은 방식으로 따라간다.
- 운영 노드의 종료는 그때 연결되어 있는 대기 사본만 기다린다. 되돌리는 전환은 대기 사본 로그에 `WAL receiver streaming from`이 다시 나온 뒤에 한다.

장애 전환 (A가 죽은 경우):

```sh
./target/release/tidemark promote -D ~/standby       # B: 받은 WAL까지로 승격 (async라 마지막 커밋 일부는 없을 수 있다)
psql -h B -c "SELECT * FROM tidemark_base_backup('sb2')"
./target/release/tidemark restore -B /backup/base/sb2 -D ~/data2 --standby     # A를 새 백업으로 다시 만든다
```

- 크래시한 옛 운영 노드는 B가 받지 못한 WAL을 가졌을 수 있고 pg_rewind가 없으므로 대기 사본으로 되돌릴 수 없다. 분기점을 넘은 대기 사본은 `... the standby needs a new base backup` 오류를 남기며 역시 새 베이스 백업으로 만든다.
- A가 정말 죽었는지는 운영자가 확인한다 (witness를 쓰면 fencing과 자동 전환이 이를 대신한다; 아래 절). 둘 다 운영 노드로 뜨면 같은 아카이브에서 timeline이 충돌한다.
- 두 노드가 같은 아카이브에 쓰면(archive_mode = on, 같은 archive_dir, 대기 사본은 `--archive`로 생성) 승격 전의 백업으로 승격 뒤의 시점까지 복구할 수 있다: `restore`는 기본으로 최신 timeline을 따라가고, `--target-timeline 1`은 옛 timeline의 끝에서 멈춘다.
- pg_stat_replication의 replay_lsn은 대기 사본이 메시지에 답할 때 갱신된다. 한가한 운영 노드에서는 다음 keepalive(wal_sender_timeout의 절반)까지 늦게 보인다.

## fencing과 자동 전환 (witness, DESIGN r25)

witness는 운영 노드에 lease를 주고 자동 승격을 결정하는 별도 프로세스다. 노드 설정에 `witness_address`가 있으면 ha 모드가 된다.

```sh
# witness (세 번째 서버가 좋다). 디렉토리와 기본 witness.conf는 없으면 만든다.
mkdir -p ~/witness && cp ~/data/repl.secret ~/witness/secret && chmod 600 ~/witness/secret
./target/release/tidemark witness -D ~/witness -c secret_file=secret
#   witness.conf: listen_addresses, port(5434), secret_file, allowed_nodes,
#                 lease_time(10s), lease_margin(2s), failover_allow_data_loss(off)

# 두 노드의 tidemark.conf (양쪽 역할의 복제 설정에 더해서)
witness_address = 'witness-host:5434'
cluster_name = 'node1'                 # 노드마다 다른 이름 (1~63바이트, 공백 없음)
replication_secret_file = 'repl.secret'   # witness의 secret_file과 같은 내용
```

- 운영 노드는 기동 복구 전에 lease를 받는다 (`writer lease of epoch N granted`). witness가 없으면 1초마다 다시 시도하며 기다린다. 다른 노드가 leader이면 `the witness says "X" leads epoch N`으로 기동을 거부한다: 그 노드의 대기 사본으로 만든다.
- lease는 lease_time의 1/3마다 갱신한다. witness에 닿지 못하면 `could not renew the writer lease` 경고 뒤 lease가 만료되고, 그다음 쓰기에서 서버가 abort한다 (`FATAL: fenced before ...`). 다른 leader가 생겼다는 응답을 받으면 바로 abort한다 (`lost the writer lease`). witness가 하나뿐이라 witness 장애는 운영 노드 정지로 이어진다.
- 자동 승격: 운영 노드가 죽거나 멈추면 lease_time + lease_margin 뒤, 운영 노드가 마지막 갱신에서 동기 상태라고 보고한 대기 사본 중 flush가 가장 앞선 것이 승격한다 (대기 사본 로그 `the witness orders this standby to lead epoch N`, 이후는 수동 승격과 같은 로그). 동기 상태였던 대기 사본이 없으면 승격하지 않고 witness가 경고만 남긴다. async 구성에서 자동 승격을 쓰려면 witness에 `failover_allow_data_loss = on` (마지막 커밋 일부를 잃을 수 있다).
- 계획된 전환: 운영 노드를 정상 종료하면(`kill -TERM`) lease를 반납하고(`gave the writer lease up at the witness`), witness는 그 WAL 끝까지 받은 동기 대기 사본을 다음 heartbeat(1초)에서 승격한다. 그 뒤 옛 운영 노드를 `tidemark make-standby`로 되돌린다. **ha 모드에서는 동기 대기 사본이 붙은 운영 노드를 재시작해도 전환이 일어난다.** `tidemark promote`는 쓸 수 없다.
- 죽었던 옛 운영 노드는 수동 전환 때와 같이 새 베이스 백업으로 대기 사본을 만든다.
- sync 모드의 강등(대기 사본 없음)은 witness가 확인한 뒤에 커밋을 푼다. witness에 닿지 못하는 동안에는 풀리지 않는다.
- witness를 재시작하면 lease_time + lease_margin 동안은 기존 leader의 갱신만 받고, leader가 다시 갱신할 때까지 동기 대기 사본 목록을 모른다(그동안 자동 승격 없음). 상태는 `witness.state`(epoch, leader)에 있다.
- 한계: lease는 "검사 → 프로세스 정지 → 쓰기" 사이의 창을 막지 못한다 (tests/fencing.rs가 failpoint로 재현). 2단계에서는 노드마다 저장소가 따로라 피해가 없지만, 공유 스토리지에서는 스토리지 레벨 fencing이 필요하다. 아카이브와 베이스 백업 디렉토리 쓰기는 검사하지 않는다.
- failpoint(debug 빌드만): `TIDEMARK_FAILPOINTS='이름=동작;...'`, 동작은 `abort`, `sleep:<ms>`, `wait:<파일>`(그 파일이 있는 동안 멈춤). 지점: `fence-checked`(fence 검사 직후, 쓰기 직전), `lease-lost`(lease를 잃은 뒤 abort 직전).

## reader 노드 (공유 스토리지, 3단계 19~21번)

reader는 writer가 돌고 있는 **같은 데이터 디렉터리**에서 뜨는 별도 프로세스다. 그 디렉터리에 아무것도 쓰지 않고 writer의 WAL을 따라간다. 디렉터리의 `tidemark.conf`는 writer의 것이므로 reader 설정은 따로 둔다.

```sh
# writer (tidemark.conf): 복제 포트를 연다
max_wal_senders = 2
replication_secret_file = 'repl.secret'

# reader 설정 파일 (예: ~/reader1.conf)
port = 5442
primary_address = 'localhost:5433'        # writer의 복제 포트
replication_secret_file = 'repl.secret'   # 데이터 디렉터리 기준 경로 (또는 절대 경로)
cluster_name = 'reader1'

./target/release/tidemark server -D ~/data --role reader --config ~/reader1.conf
```

- 로그: `reader indexed the WAL from X to Y`, `reader attached to the writer`. writer 쪽은 `reader "reader1" ... attached`, `pg_stat_replication`에 한 행(state streaming, sync_state async, replay_lsn이 reader의 재생 위치).
- 읽기 전용 접속(21번): reader 설정의 `port`로 psql을 붙인다. writer에 붙어 안전 지점까지 재생하고 스냅샷이 생기면(`reader has snapshots as of X`, 부착 후 곧) 접속을 받고, 그 전에는 57P03으로 거절한다. SELECT만 되고 INSERT/UPDATE/DELETE, DDL, VACUUM 등은 25006이다. writer의 커밋은 reader가 재생한 만큼 보인다(`SELECT pg_current_wal_lsn()`이 reader에서는 재생 위치).
- xmin 피드백: reader의 열린 스냅샷은 writer의 vacuum을 붙잡는다(PG hot_standby_feedback과 같음). reader에서 `BEGIN ISOLATION LEVEL REPEATABLE READ`를 오래 열어 두면 writer의 죽은 행이 그동안 남는다.
- 충돌: reader의 문장이 `ERROR 40001 canceling statement due to conflict with recovery`로 실패하면 다시 실행하면 된다(블록 안이었다면 ROLLBACK 후). writer가 DROP한 테이블을 그 전에 잡은 스냅샷으로 읽었거나, writer가 reader의 xmin을 알기 전에(부착 직후, 끊겨 있던 동안) vacuum이 지운 행이 필요한 스냅샷이다. 후자는 reader 로그에 `replay at X removes rows deleted up to transaction N: ... conflict with it`가 남는다. 재생은 질의를 기다리지 않는다.
- 문장이 57P03으로 실패하면 reader가 그 순간 페이지를 보증하지 못한 것이다(끊김, 제외, 재부착 중): 잠시 뒤 다시 시도한다.
- reader는 동기 복제 대상이 아니다. max_wal_senders 한 자리를 쓴다. witness가 있으면 writer 장애 때 승격 대상이다(아래 "writer 장애 시 reader 승격").
- writer는 붙어 있는 reader가 필요하다고 보고한 지점부터 WAL 세그먼트를 지우지 않는다. writer가 재시작해도 reader는 그대로 두면 다시 붙는다.
- flush 제약(20번): reader가 붙어 있는 동안 writer는 모든 reader가 재생한 위치보다 새로운 페이지를 디스크에 쓰지 않는다. 꼭 써야 하는 쓰기(버퍼 교체, 체크포인트)는 reader를 기다린다.
- 지연 한도(writer 설정): `reader_flush_timeout = 5s`(쓰기가 이만큼 기다리면 아직 뒤처진 reader를 제외), `reader_max_lag = 0`(reader가 이만큼의 WAL보다 뒤처지면 제외; 0은 한도 없음, 단위 없으면 MB). 제외하면 writer 로그에 `reader "reader1" ... excluding it`이 남고 pg_stat_replication에서 사라진다.
- 제외되거나 연결이 끊긴 reader는 프로세스를 유지한 채 알고 있는 WAL을 따라잡은 뒤 다시 붙는다(`wal_retrieve_retry_interval`마다 시도). 붙을 때 writer의 flush 위치까지 재생하면 `reader is consistent with the writer's disk at X`를 남긴다 — 그때부터 디스크의 페이지가 재생 위치보다 새롭지 않다(21번에서 질의를 받을 조건).
- 필요한 WAL 세그먼트가 이미 지워졌으면 reader는 `FATAL the writer no longer has the WAL this reader needs`를 남기고 종료한다. 다시 띄우면 writer의 현재 체크포인트부터 시작한다.
- 한계: reader는 시작한 timeline에 머문다(공유 디렉터리에서 PITR이나 수동 승격으로 timeline이 바뀌면 reader를 다시 띄운다; reader 승격은 timeline을 바꾸지 않는다). 얼었다 깨어난 reader는 끊긴 것을 알아채기 전까지 재생 위치보다 새로운 페이지를 읽을 수 있고, 그런 페이지를 읽은 문장은 57P03으로 실패한다.

## writer 장애 시 reader 승격 (공유 스토리지, 3단계 22번)

witness가 있는 공유 스토리지 구성에서는 writer가 죽거나 멈추면 reader 하나가 같은 프로세스에서 writer가 된다. 설계는 DESIGN r30 (ha_and_backup_design [reader 승격]).

```sh
# 모든 노드의 설정 파일 (writer의 tidemark.conf, reader의 ~/readerN.conf): 누구나 writer가 될 수 있으므로
# writer의 설정과 reader의 설정을 모두 둔다.
witness_address = 'witness-host:5434'
cluster_name = 'node1'                     # 노드마다 다른 이름
replication_secret_file = '/path/repl.secret'
max_wal_senders = 4
replication_port = 5433                    # 노드마다 자기 포트
primary_address = 'node2:5433,node3:5433'  # 다른 노드들의 복제 포트 목록 (쉼표)

# 기동은 그대로: writer는 `tidemark server -D ~/data`, reader는 `--role reader --config ~/readerN.conf`
```

- 승격: writer의 lease_time + lease_margin이 지나면 witness가 그 뒤 처음 heartbeat한 reader에게 지시한다 (`the witness orders this reader to lead epoch N` → `starting as the writer` → `ready to accept connections`). reader는 갱신으로 lease를 확인한 뒤 세션과 리스너를 닫고, 공유 디렉터리의 크래시 복구로 writer 기동을 한다. **reader에 붙어 있던 세션은 끊긴다**(같은 포트로 다시 접속). 걸리는 시간은 lease 만료 대기 + 크래시 복구 시간이다.
- timeline은 바뀌지 않는다(공유 WAL은 한 갈래다). control 파일의 epoch가 오르고 WAL에 EPOCH 레코드가 남는다.
- 다른 reader는 WAL에서 새 epoch를 보면 옛 writer와의 연결을 끊고(`... is of epoch 1, but the WAL is written by the writer of epoch 2`) primary_address 목록에서 새 writer를 찾아 붙는다 (`reader attached to the writer at <주소>`).
- 대기 사본(자기 저장소)도 primary_address에 목록을 주면 새 writer에 이어 붙는다. timeline 전환도 새 베이스 백업도 없다 (`WAL receiver streaming from <새 writer 주소> ... on timeline 1`).
- 승격 순서: heartbeat하는 reader가 있으면 동기 대기 사본보다 reader가 먼저다. lease_time 동안 heartbeat한 reader가 없을 때만 대기 사본이 승격한다(이때는 2단계처럼 새 timeline).
- 옛 writer: 죽었다가 writer로 다시 띄우면 `the witness says "X" leads epoch N`으로 거절된다. `--role reader`로 띄우면 새 writer의 reader가 된다(공유 디렉터리라 베이스 백업이 필요 없다). 얼어 있다 깨어난 옛 writer는 다음 쓰기에서 abort한다.
- writer를 정상 종료하면 lease 만료를 기다리지 않고 reader가 넘겨받는다. **witness가 있는 구성에서 writer를 재시작하면 reader로의 전환이 일어난다.**
- 한계: lease는 "검사 → 정지 → 쓰기" 사이의 창을 막지 못하고, 공유 스토리지에서는 그 쓰기가 새 writer의 데이터를 덮을 수 있다(스토리지 레벨 fencing 없음). 새 EPOCH 레코드를 아직 읽지 못한 reader는 깨어난 옛 writer에 잠깐 붙을 수 있다(그 reader의 첫 보고가 옛 writer의 쓰기를 일으켜 abort시킨다). 대기 사본은 epoch를 보지 않아, 얼어 있는 옛 writer와의 연결은 수신 timeout으로 끊긴 뒤에야 다음 주소로 간다(시험하지 않음). 새 writer 주소를 알려 주는 등록소는 없다: 목록에 없는 노드는 찾지 못한다.

## Claude Code로 이어서 작업하기

1. 저장소 루트에서 Claude Code를 실행한다. `CLAUDE.md`가 자동으로 읽힌다.
2. 진행 상황은 `docs/PROGRESS.md`, 모든 설계 결정은 `DESIGN.md`, 구현 중 남긴 미결 사항은 `docs/notes.md`에 있다.
3. 첫 요청 예: "docs/PROGRESS.md와 CLAUDE.md의 현재 단계를 읽고, 그 단계의 설계부터 이어서 진행해줘."
4. 이전 VM에서의 대화 기록은 넘어오지 않는다. 필요한 맥락은 위 세 문서와 커밋 메시지에 남겨 두었다.
