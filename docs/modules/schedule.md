# Module `tasks.schedule`

Import: `import tasks.schedule`
Source: `schedule/schedule.v`
Error codes: `30600..30699`
Runtime dependencies: `collections.slots`, `memory`, `base.errors`, `base.context`, `base.clock`, `sync`, `sync.stdatomic`, `time`.

## Responsibility

Monotonic timing-wheel job scheduling (`WheelScheduler`) and explicit-timezone
civil calendar evaluation (`Schedule`), reusing `base.context.MonotonicClockRef`
and `base.clock.Timestamp` without duplicating clock abstractions:
- Hashed timing-wheel `WheelScheduler` with bounded jobs (`max_jobs`),
  generational `JobId` cancellation returning explicit `CancelOutcome`, and
  explicit periodic `OverrunPolicy` + `JobFailurePolicy`.
- Strict 5-field civil cron `Schedule` (`next_after` and bounded
  `next_after_bounded` with fail-closed `SearchBudget`) with explicit
  `TimezoneSpec` and `DstPolicy` (never consulting hidden OS local timezone
  rules).

## Error Codes

| Constant | Code | `base.errors.Code` | Trigger |
|---|---|---|---|
| `err_invalid_config` | `30601` | `.invalid_input` | Non-positive `max_jobs`/`tick_ns`/`max_catchup`, `wheel_slots < 2`, or invalid clock |
| `err_uninitialized` | `30602` | `.invalid_input` | Operation on zero-value or destroyed `WheelScheduler` / `Schedule` |
| `err_closed` | `30603` | `.closed` | Scheduling on closed `WheelScheduler` |
| `err_canceled` | `30604` | `.canceled` | `run_until` or `tick` canceled via `ctx` |
| `err_deadline_exceeded` | `30605` | `.timeout` | `run_until` or `tick` deadline expired |
| `err_limit_exceeded` | `30606` | `.limit_exceeded` | `max_jobs` active job limit reached, slot generation exhausted, or `Schedule.next_after_bounded` `SearchBudget` exhausted before confirming the earliest occurrence |
| `err_invalid_job_id` | `30607` | `.invalid_input` | Zero-value or malformed `JobId` |
| `err_scheduler_mismatch` | `30608` | `.conflict` | `JobId` belongs to a different `WheelScheduler` |
| `err_overflow` | `30609` | `.invalid_input` | `now_ns + delay_ns` or `due_ns + period_ns` `u64` overflow |
| `err_invalid_schedule` | `30610` | `.invalid_input` | Malformed cron expression, unsorted/invalid `DstTransition`, or invalid `TimezoneSpec` / `.unset` `DstPolicy` |
| `err_invalid_input` | `30611` | `.invalid_input` | Nil callback, `period_ns == 0`, `.unset` `OverrunPolicy`/`JobFailurePolicy`, invalid `Timestamp`, non-positive `SearchBudget` bounds, or `poll_step <= 0` |
| `err_no_next_run` | `30612` | `.not_found` | No matching civil date within 400-year Gregorian search window (e.g., Feb 30) |
| `err_invalid_context` | `30613` | `.invalid_input` | Uninitialized `base.context.Context{}` |

## Public API

```v
pub enum OverrunPolicy {
	unset
	fixed_delay
	fixed_rate_coalesce
	fixed_rate_catchup
}

pub enum JobFailurePolicy {
	unset
	continue_periodic
	cancel_periodic
}

pub enum CancelOutcome {
	unset
	canceled
	already_fired
	already_canceled
	in_progress
	stale // slot generation reused past bounded tombstone history
}

pub enum DstPolicy {
	unset
	fixed_offset
	skip_nonexistent_and_first_ambiguous
	shift_forward_and_first_ambiguous
}

pub type JobFn = fn (mut bctx.Context, voidptr) !

pub struct WheelSchedulerConfig {
pub:
	max_jobs    int                    // >= 1
	wheel_slots int                    // >= 2
	tick_ns     u64                    // >= 1
	max_catchup int                    // >= 1
	clock       bctx.MonotonicClockRef // valid
}

pub struct TickReport {
pub:
	fired        int
	failed       int
	missed_runs  u64
	has_next_due bool
	next_due_ns  u64
}

pub struct SchedulerStats {
pub:
	active_jobs        int
	max_jobs           int
	total_scheduled    u64
	total_fired        u64
	total_failed       u64
	total_canceled     u64
	total_missed_runs  u64
	current_wheel_tick u64
}

pub struct DstTransition {
pub:
	utc_epoch_sec      i64
	old_offset_minutes int // -1439..+1439
	new_offset_minutes int // -1439..+1439
}

pub struct TimezoneSpec {
pub:
	offset_minutes int             // -1439..+1439
	dst_policy     DstPolicy       // != .unset
	transitions    []DstTransition // cloned by parse_cron; must be strictly ascending in utc_epoch_sec
}

pub struct SearchBudget {
pub:
	max_day_probes int // >= 1
	max_candidates int // >= 1
}
```

Thread-safety: `WheelScheduler` is mutex-guarded (safe to call `after`/`every`/
`cancel`/`close` from other threads or reentrantly from inside a `JobFn`
executing during `tick()`). `Schedule` is immutable after `parse_cron` and safe
for concurrent `next_after` and `next_after_bounded` reads until `destroy()`.

- `new_wheel_scheduler(cfg WheelSchedulerConfig) !WheelScheduler` (0 hidden threads)
- `(mut s WheelScheduler) after(delay_ns u64, cb JobFn, user_data voidptr) !JobId`
- `(mut s WheelScheduler) every(period_ns u64, policy OverrunPolicy, on_fail JobFailurePolicy, cb JobFn, user_data voidptr) !JobId`
- `(mut s WheelScheduler) cancel(id JobId) !CancelOutcome`
- `(mut s WheelScheduler) tick(mut ctx bctx.Context) !TickReport`
- `(s &WheelScheduler) next_due_ns() ?u64`
- `(mut s WheelScheduler) run_until(mut ctx bctx.Context, poll_step time.Duration) !` (returns normally when `close()` is called; returns `err_canceled`/`err_deadline_exceeded` when `ctx` ends)
- `(mut s WheelScheduler) close()` / `(s &WheelScheduler) stats() SchedulerStats` / `(mut s WheelScheduler) destroy()`
- `(id JobId) is_valid() bool` / `(id JobId) equals(other JobId) bool`
- `parse_cron(expr string, tz TimezoneSpec) !Schedule` (clones `tz.transitions`; caller keeps ownership of input slice)
- `(s &Schedule) next_after(after clock.Timestamp) !clock.Timestamp`
- `(s &Schedule) next_after_bounded(after clock.Timestamp, budget SearchBudget) !clock.Timestamp`
- `(mut s Schedule) destroy()`

## Cron Grammar & Key Invariants

1. **5-field cron grammar:** `minute(0-59) hour(0-23) dom(1-31) month(1-12) dow(0-7)`
   separated by ASCII whitespace. Each field supports `*`, exact integers,
   inclusive ranges `a-b` (`a <= b`), steps `*/s` / `a-b/s` (`s >= 1`), and
   comma-separated lists. `0` and `7` both denote Sunday. Month/weekday names
   are rejected (`err_invalid_schedule`). Standard Vixie-cron rule: when BOTH
   `dom` and `dow` are restricted (not `*`), a date matches if EITHER `dom` OR
   `dow` matches; when either is `*`, BOTH must match.
2. **Reentrancy & cancellation race outcomes:** `tick()` releases the internal
   mutex while invoking `cb(mut ctx, user_data)`. Calling `cancel(id)` on the
   running job returns `.in_progress` and prevents periodic rescheduling;
   calling `after`/`every`/`cancel` on other jobs is safe. Tombstones record
   `.already_fired` / `.already_canceled` for the latest generation in each
   slot; earlier generations after reuse return `.stale`.
3. **Explicit overrun & failure policies:** Periodic jobs obey `.fixed_delay`,
   `.fixed_rate_coalesce`, or `.fixed_rate_catchup` (capped at `max_catchup`
   fires per `tick()`), and `.continue_periodic` / `.cancel_periodic` on error.
4. **Deterministic DST evaluation (`O(log T)`):** Spring-forward nonexistent
   local times are skipped (`.skip_nonexistent_and_first_ambiguous`) or shifted
   forward by the transition delta with the active UTC offset resolved at the
   resulting instant (`.shift_forward_and_first_ambiguous`); fall-back
   ambiguous local times fire strictly on the earliest actual UTC occurrence.
   Transition lookups use `O(log T)` binary search on locally-ordered
   transition tables and bisected UTC-segment membership for overlapping
   synthetic transitions; initial search and confirmation horizons are derived
   from validated transition offset extrema.
5. **Bounded search (`next_after_bounded`):** Enforces explicit, fail-closed
   limits on both civil-day probes (`max_day_probes >= 1`, capping impossible
   expressions like `0 0 30 2 *`) and minute-candidate evaluations
   (`max_candidates >= 1`). Zero or negative bounds return `err_invalid_input`.
   If either bound exhausts before the earliest UTC occurrence is confirmed
   (including during DST shift confirmation horizons), `next_after_bounded`
   returns `err_limit_exceeded` (`30606`) and never returns a provisional best
   timestamp. `err_no_next_run` (`30612`) is returned when no occurrence exists
   in the 400-year Gregorian window (146,098 inclusive days for steady offsets,
   or up to 146,100 days across an active extreme transition lookback, clamped
   to civil years `0000..9999`) within budget.
