SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
export V_C_ERROR_BUG_REPORT_DISABLED := 1

# Verified compiler baseline is pinned in .v-version and tools/v-commit.
# If bootstrapping a local compiler archive under .toolchain/v, verify its
# SHA-256 before extraction and remove .toolchain/v/AGENTS.md after unzipping.
V ?= $(or $(wildcard .toolchain/v/v),$(shell command -v v))
VLINT ?= $(shell command -v vlint)
DRIFT ?= $(shell command -v drift)
VERSION := $(shell sed -n "s/^[[:space:]]*version: '\(.*\)'[[:space:]]*$$/\1/p" v.mod)
EPOCH := $(shell git log -1 --format=%ct 2>/dev/null || date +%s)
OUT ?= .build/dist
BIN ?=
MODULE_DIRS := workers byteio reactor actors schedule resilience
FMT_TARGETS := $(wildcard *.v) $(MODULE_DIRS) examples
VMODULES_PATH := $(shell dirname '$(CURDIR)'):$(HOME)/.vmodules
VMOD_ROOT := $(CURDIR)/.build/vmodules
VMODULES_PATH := $(VMOD_ROOT):$(VMODULES_PATH)

# The reactor fallback backend is not built on Linux.
COVERAGE_FILES := actors/actors.v actors/drr.v byteio/byteio.v reactor/reactor.v \
	reactor/reactor_linux.c.v reactor/timer_heap.v resilience/resilience.v \
	schedule/schedule.v tasks.v workers/region.v workers/stealing/stealing.v workers/workers.v

.PHONY: vmod-shim test coverage fmt vet lsan tsan lint check-imports check-docs ext-probe drift-check drift-gate bridge-provenance check package clean

vmod-shim:
	@mkdir -p '$(VMOD_ROOT)'
	@ln -sfn '$(CURDIR)' '$(VMOD_ROOT)/tasks'

test: vmod-shim
	V='$(V)' VMODULES='$(VMODULES_PATH)' python3 tools/test.py

coverage: vmod-shim
	rm -rf -- .build/cover
	mkdir -p .build/cover
	V_C_ERROR_BUG_REPORT_DISABLED=1 VMODULES='$(VMODULES_PATH)' '$(V)' -coverage .build/cover test $(wildcard *_test.v) $(MODULE_DIRS)
	'$(V)' cover --json .build/cover/report.json .build/cover
	@expected=(); for file in $(COVERAGE_FILES); do \
		path=$$(realpath -e -- "$$file"); expected+=(--expect "$$path"); \
	done; python3 tools/check_v_coverage.py .build/cover/report.json --fail-under 60 "$${expected[@]}"

fmt:
	'$(V)' fmt -verify $(FMT_TARGETS)

vet: vmod-shim
	@out=$$(VMODULES='$(VMODULES_PATH)' '$(V)' vet $(FMT_TARGETS) 2>&1); \
	if [ -n "$$out" ]; then echo "$$out" >&2; exit 1; fi

# Compile and run every module test binary AND public example directly under
# -gc none + ASan/LSan/UBSan to verify 0 leaks without instrumenting vtest.
lsan: vmod-shim
	@mkdir -p .build/lsan
	@mapfile -t test_files < <(find . \( -path './tools' -o -path './.build' -o -path './.vendor' -o -path './.drift*' -o -path './.toolchain' \) -prune -o -type f -name '*_test.v' -print | sed 's|^\./||' | sort); \
	if [ "$${#test_files[@]}" -eq 0 ]; then echo "no *_test.v files found" >&2; exit 1; fi; \
	for f in "$${test_files[@]}"; do \
		slug="$${f%.v}"; \
		slug="$${slug//\//_}"; \
		out=".build/lsan/$$slug"; \
		echo "[lsan] $$f"; \
		VMODULES='$(VMODULES_PATH)' '$(V)' -nocache -skip-running -gc none -cc gcc -cflags '-O0 -fsanitize=address,leak,undefined' -o "$$out" "$$f"; \
		ASAN_OPTIONS=detect_leaks=1:halt_on_error=1 LSAN_OPTIONS=exitcode=23 \
		UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1 "$$out"; \
	done
	@shopt -s nullglob; examples=(examples/*/main.v); \
	if [ "$${#examples[@]}" -eq 0 ]; then echo "no examples/*/main.v files found" >&2; exit 1; fi; \
	for f in "$${examples[@]}"; do \
		dir="$${f%/main.v}"; \
		out=".build/lsan/$${dir//\//_}"; \
		echo "[lsan] $$f"; \
		VMODULES='$(VMODULES_PATH)' '$(V)' -nocache -gc none -cc gcc -cflags '-O0 -fsanitize=address,leak,undefined' -o "$$out" "$$dir"; \
		ASAN_OPTIONS=detect_leaks=1:halt_on_error=1 LSAN_OPTIONS=exitcode=23 \
		UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1 "$$out" >/dev/null; \
	done

# All 17 unit + law test suites run under GCC ThreadSanitizer (-gc none).
# Disable ASLR for GCC TSan's shadow memory.
TSAN_TESTS := tasks_test.v tasks_laws_test.v \
	workers/workers_test.v workers/workers_laws_test.v \
	workers/region_test.v \
	workers/stealing/stealing_test.v workers/stealing/stealing_laws_test.v \
	byteio/byteio_test.v byteio/byteio_laws_test.v \
	reactor/reactor_test.v reactor/reactor_laws_test.v \
	actors/actors_test.v actors/actors_laws_test.v \
	schedule/schedule_test.v schedule/schedule_laws_test.v \
	resilience/resilience_test.v resilience/resilience_laws_test.v

tsan: vmod-shim
	@mkdir -p .build/tsan
	@for f in $(TSAN_TESTS); do \
		slug="$${f%.v}"; \
		out=".build/tsan/$${slug//\//_}"; \
		echo "[tsan] $$f"; \
		VMODULES='$(VMODULES_PATH)' '$(V)' -nocache -skip-running -gc none -cc gcc -cflags '-O0 -fsanitize=thread' -o "$$out" "$$f"; \
		TSAN_OPTIONS=halt_on_error=1 setarch "$$(uname -m)" -R "$$out"; \
	done

# Verify external VMODULES consumer can import tasks + all 7 submodules,
# compile AND execute cleanly under both default GC and -gc none + ASan/LSan/UBSan.
ext-probe: vmod-shim
	@tmp='$(CURDIR)/.build/ext-probe.'$$$$; mkdir "$$tmp"; \
	trap 'rm -rf "$$tmp"' EXIT; \
	printf 'module main\nimport base.clock as bclock\nimport base.context as bctx\nimport base.errors\nimport time\nimport tasks\nimport tasks.workers\nimport tasks.workers.stealing\nimport tasks.byteio\nimport tasks.reactor\nimport tasks.actors\nimport tasks.schedule\nimport tasks.resilience\nfn probe() ! {\n\t_ = tasks.version\n\tmut root := bctx.background()\n\tmut sc := tasks.new_scope(mut root, tasks.ScopeConfig{ max_callbacks: 4, max_children: 4 })!\n\tdefer { sc.destroy() }\n\tmut pool := workers.new_pool(workers.PoolConfig{ worker_count: 1, queue_capacity: 4, max_callbacks: 4, max_children: 4 })!\n\tdefer { pool.destroy() }\n\t_ = workers.compute_guided_chunk_size(100, 4, 4, 2)!\n\tmut dq := stealing.new_work_deque[int](stealing.WorkDequeConfig{ capacity: 4, max_stealers: 2 })!\n\tdefer { dq.destroy() }\n\tmut sbuf := []int{len: 2, cap: 2}\n\tdefer { unsafe { sbuf.free() } }\n\t_ = dq.steal_batch_into(mut sbuf, 2)!\n\tmut pipe := byteio.new_byte_pipe(byteio.BytePipeConfig{ capacity: 16 })!\n\tdefer { pipe.destroy() }\n\tmut rx := reactor.new_reactor(reactor.ReactorConfig{ max_registrations: 4, max_timers: 4, max_completions: 4, poll_step: 5 * time.millisecond, clock: bctx.system_monotonic_source() })!\n\tdefer { rx.destroy() }\n\tmut mb := actors.new_mailbox[int](actors.MailboxConfig{ capacity: 4 })!\n\tdefer { mb.destroy() }\n\tmut drr := actors.new_drr_dispatcher[int](actors.DrrConfig{ max_queues: 2 })!\n\tdefer { drr.destroy() }\n\tmut sch := schedule.new_wheel_scheduler(schedule.WheelSchedulerConfig{ max_jobs: 4, wheel_slots: 8, tick_ns: 1_000_000, max_catchup: 1, clock: bctx.system_monotonic_source() })!\n\tdefer { sch.destroy() }\n\tmut cron := schedule.parse_cron('\''0 9 * * 1-5'\'', schedule.TimezoneSpec{ offset_minutes: 0, dst_policy: .fixed_offset })!\n\tdefer { cron.destroy() }\n\twall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual)!\n\t_ = cron.next_after_bounded(wall, schedule.SearchBudget{ max_day_probes: 7, max_candidates: 1 })!\n\tmut br := resilience.new_breaker(resilience.BreakerConfig{ failure_threshold: 2, success_threshold: 1, open_duration_ns: 1_000_000, half_open_max_probes: 1, probe_timeout_ns: 10_000_000, clock: bctx.system_monotonic_source() })!\n\tdefer { br.destroy() }\n}\nfn main() {\n\tprobe() or {\n\t\terrors.destroy_error(err)\n\t\texit(1)\n\t}\n}\n' > "$$tmp/ext_probe.v"; \
	VMODULES='$(VMODULES_PATH)' '$(V)' -W -o "$$tmp/ext_gc" "$$tmp/ext_probe.v"; \
	"$$tmp/ext_gc"; \
	VMODULES='$(VMODULES_PATH)' '$(V)' -W -nocache -gc none -cc gcc -cflags '-O0 -fsanitize=address,leak,undefined' -o "$$tmp/ext_lsan" "$$tmp/ext_probe.v"; \
	ASAN_OPTIONS=detect_leaks=1:halt_on_error=1 LSAN_OPTIONS=exitcode=23 UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1 "$$tmp/ext_lsan"

lint:
	@test -n '$(VLINT)' || { echo 'vlint not found in PATH' >&2; exit 2; }
	'$(VLINT)' check-config --config vlint.toml .
	'$(VLINT)' --config vlint.toml --fail-on-warn --check-suppressions .

check-imports:
	python3 tools/check_imports.py

check-docs: vmod-shim
	V='$(V)' VMODULES='$(VMODULES_PATH)' python3 tools/check_docs.py --check-snippets

drift-check:
	@test -n '$(DRIFT)' || { echo 'drift not found in PATH' >&2; exit 2; }
	'$(DRIFT)' check .drift

drift-gate: bridge-provenance vmod-shim
	@test -n '$(DRIFT)' || { echo 'drift not found in PATH' >&2; exit 2; }
	@rm -rf .build/events .build/mut-events .build/resolved
	@mkdir -p .build/resolved .build/events .build/mut-events
	'$(DRIFT)' show .drift/contracts --as json --out .build/resolved >/dev/null
	'$(DRIFT)' mutants .drift/contracts --out .build/mutants.json >/dev/null
	VJOBS=1 VMODULES='$(VMODULES_PATH):$(CURDIR)/tools/drift/bridges' DRIFT_CLI='$(DRIFT)' \
		DRIFT_RESOLVED=.build/resolved DRIFT_EVENTS=.build/events \
		DRIFT_MUTANTS=.build/mutants.json DRIFT_MUTATION_EVENTS=.build/mut-events \
		'$(V)' -W -gc none test tools/drift/tests
	'$(DRIFT)' gate .drift/contracts --events .build/events \
		--mutants .build/mutants.json --mutation-events .build/mut-events --explain

bridge-provenance:
	sha256sum -c --quiet tools/drift/bridges/drift_v/PROVENANCE.sha256

check: check-imports check-docs ext-probe fmt vet test lsan tsan lint drift-check drift-gate bridge-provenance

package:
	tools/package.sh tasks '$(VERSION)' '$(EPOCH)' '$(OUT)' $(if $(BIN),'$(BIN)')

clean:
	rm -rf .build dist
