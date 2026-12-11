# Tidemark build and install (DESIGN tasks 28).
#
#   make                  static binary (musl, no shared libraries)
#   make native           dynamic binary against the host glibc (faster
#                         allocator; use it for benchmarks)
#   make install          install the static binary and the systemd unit
#   make install-native   install the native binary instead
#   make uninstall
#   make check            the four completion checks (build, test, clippy, fmt)
#   make dist             tarball: binary, unit, docs
#
# PREFIX (default /usr/local) and DESTDIR (staging root for packagers)
# work as usual: make install PREFIX=/opt/tidemark DESTDIR=/tmp/pkg

CARGO   ?= cargo
PREFIX  ?= /usr/local
DESTDIR ?=
BINDIR  := $(PREFIX)/bin
DATADIR := $(PREFIX)/share/tidemark
DOCDIR  := $(PREFIX)/share/doc/tidemark

MUSL    := x86_64-unknown-linux-musl
STATIC  := target/$(MUSL)/release/tidemark
NATIVE  := target/release/tidemark
VERSION := $(shell sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -n 1)
DIST    := tidemark-$(VERSION)-$(MUSL)

# Where the systemd unit expects the binary (dist: after unpacking into
# /usr/local).
UNIT_BINDIR ?= $(BINDIR)

# psm (sqlparser's stack guard) assembles a .s file with a C compiler; the
# host gcc assembles x86_64 for musl as well, so no musl-gcc is needed.
MUSL_CC ?= gcc

.PHONY: all static native install install-native uninstall check dist clean

all: static

static:
	@rustup target list --installed 2>/dev/null | grep -qx $(MUSL) || { \
	  echo "missing Rust target: run 'rustup target add $(MUSL)' (or use 'make native')"; exit 1; }
	CC_x86_64_unknown_linux_musl=$(MUSL_CC) $(CARGO) build --release --locked --target $(MUSL)

native:
	$(CARGO) build --release --locked

# Install from what was built: 'make install' runs no cargo, so it can be
# run as root after building as a user.
install:
	@test -x $(STATIC) || { echo "build first: make"; exit 1; }
	$(MAKE) --no-print-directory install-files BIN=$(STATIC)

install-native:
	@test -x $(NATIVE) || { echo "build first: make native"; exit 1; }
	$(MAKE) --no-print-directory install-files BIN=$(NATIVE)

.PHONY: install-files
install-files:
	install -d $(DESTDIR)$(BINDIR) $(DESTDIR)$(DATADIR) $(DESTDIR)$(DOCDIR)
	install -m 0755 -s $(BIN) $(DESTDIR)$(BINDIR)/tidemark
	sed 's|@BINDIR@|$(UNIT_BINDIR)|g' packaging/tidemark.service > $(DESTDIR)$(DATADIR)/tidemark.service
	chmod 0644 $(DESTDIR)$(DATADIR)/tidemark.service
	install -m 0644 docs/SETUP.md $(DESTDIR)$(DOCDIR)/SETUP.md

uninstall:
	rm -f $(DESTDIR)$(BINDIR)/tidemark
	rm -f $(DESTDIR)$(DATADIR)/tidemark.service
	rm -f $(DESTDIR)$(DOCDIR)/SETUP.md
	-rmdir $(DESTDIR)$(DATADIR) $(DESTDIR)$(DOCDIR) 2>/dev/null

check:
	$(CARGO) build
	$(CARGO) test
	$(CARGO) clippy --all-targets -- -D warnings
	$(CARGO) fmt --check

dist: static
	rm -rf target/dist/$(DIST)
	$(MAKE) --no-print-directory install-files BIN=$(STATIC) \
	  DESTDIR=$(CURDIR)/target/dist/$(DIST) PREFIX= UNIT_BINDIR=/usr/local/bin
	tar -C target/dist -czf target/dist/$(DIST).tar.gz $(DIST)
	@echo "target/dist/$(DIST).tar.gz"

clean:
	$(CARGO) clean
