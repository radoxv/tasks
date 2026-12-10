# Module `tasks` (Root)

Import: `import tasks`
Source: `tasks.v`
Error codes: `30000..30099`
Runtime dependencies: `base.errors`, `base.context`, `memory`, `sync`, `sync.stdatomic`, `time`.

## Responsibility

Root module providing `tasks.version` (`'0.1.0'`) and structured concurrency
primitives built directly on `base.context.Context`:
- `Scope`: structured cancellation parent owning a child `base.context.Context`
  with deadline clamping, local error-code translation, and structured child
  constructors (`spawn_task`, `new_group`, `child`).
- `Task[T]`: single-value asynchronous computation with cooperative `wait` and
  unconditional private OS thread join on `destroy()`.
- `TaskGroup`: bounded structured task group with explicit concurrency ceiling
  (`max_concurrency`), cooperative `wait(mut ctx)`, and explicit `ErrorPolicy`
  (`.fail_fast` or `.collect_all`).

## Error Codes

| Constant | Code | `base.errors.Code` | Trigger |
|---|---|---|---|
| `err_invalid_config` | `30001` | `.invalid_input` | Non-positive bounds or `.unset` `ErrorPolicy` |
| `err_uninitialized` | `30002` | `.invalid_input` | Operation on zero-value or destroyed handle |
| `err_closed` | `30003` | `.closed` | `spawn()` after `wait()` or `close()` |
| `err_canceled` | `30004` | `.canceled` | Wait or scope canceled cooperatively |
| `err_deadline_exceeded` | `30005` | `.timeout` | Wait or scope deadline expired |
| `err_limit_exceeded` | `30006` | `.limit_exceeded` | `max_tasks` or context children limit reached |
| `err_invalid_context` | `30007` | `.invalid_input` | Uninitialized `base.context.Context{}` |
| `err_already_consumed` | `30008` | `.conflict` | Second `wait()` or `try_take()` on `Task[T]` |
| `err_group_failed` | `30009` | `.internal` | `TaskGroup.wait()` with one or more task failures under `.collect_all` |
| `err_invalid_input` | `30010` | `.invalid_input` | Nil work callback or negative timeout |
| `err_context_callbacks_full` | `30011` | `.limit_exceeded` | Context `max_callbacks` exhausted during wait |

## Public API

### Constants & Enums
- `pub const version = '0.1.0'`
- `pub enum ErrorPolicy { unset, fail_fast, collect_all }`
- `pub enum TaskStatus { unset, running, succeeded, failed, canceled }`

### `Scope` (single owner; `cancel()` thread-safe)
```v
pub struct ScopeConfig {
pub:
	max_callbacks int // >= 1
	max_children  int // >= 1
}
```
- `new_scope(mut parent bctx.Context, cfg ScopeConfig) !Scope`
- `new_scope_with_timeout(mut parent bctx.Context, timeout time.Duration, cfg ScopeConfig) !Scope` (`timeout >= 0`)
- `new_scope_with_deadline(mut parent bctx.Context, deadline_ns u64, cfg ScopeConfig) !Scope`
- `(mut s Scope) child(cfg ScopeConfig) !Scope`
- `(mut s Scope) spawn_task[T](cfg TaskConfig, work TaskFn[T], user_data voidptr) !Task[T]`
- `(mut s Scope) new_group(cfg GroupConfig) !TaskGroup`
- `(mut s Scope) derive_context(cfg ScopeConfig) !(bctx.Context, bctx.Cancel)`
- `(s &Scope) check() !` (returns local `30002`/`30004`/`30005`)
- `(s &Scope) is_done() bool`
- `(s &Scope) cause_code() int` (returns `0`, `30002`, `30004`, or `30005`)
- `(s &Scope) remaining() ?time.Duration`
- `(mut s Scope) cancel()` / `(mut s Scope) close()` / `(mut s Scope) destroy()`

### `Task[T]` (single owner; `cancel()` thread-safe)
```v
pub type TaskFn[T] = fn (mut bctx.Context, voidptr) !T

pub struct TaskConfig {
pub:
	max_callbacks int // >= 1
	max_children  int // >= 1
}
```
- `spawn_task[T](mut parent bctx.Context, cfg TaskConfig, work TaskFn[T], user_data voidptr) !Task[T]`
- `(mut t Task[T]) wait(mut wait_ctx bctx.Context) !T`
- `(mut t Task[T]) try_take() !(T, bool)`
- `(mut t Task[T]) cancel()`
- `(t &Task[T]) status() TaskStatus`
- `(t &Task[T]) is_done() bool`
- `(mut t Task[T]) destroy()`

### `TaskGroup` (single owner; `cancel()` thread-safe)
```v
pub type GroupWorkFn = fn (mut bctx.Context, voidptr) !

pub struct GroupConfig {
pub:
	max_tasks       int         // >= 1
	max_concurrency int         // >= 1
	max_errors      int         // >= 1
	error_policy    ErrorPolicy // != .unset
	max_callbacks   int         // >= 1
	max_children    int         // >= 1
}

pub struct GroupErrorEntry {
pub:
	task_index int
	code       int
	category   errors.Code
}

pub struct GroupReport {
pub:
	total                int
	succeeded            int
	failed               int
	canceled             int
	recorded_errors      int
	dropped_errors       int
	first_error_code     int
	first_error_category errors.Code
}
```
- `new_group(mut parent bctx.Context, cfg GroupConfig) !TaskGroup`
- `(mut g TaskGroup) spawn(work GroupWorkFn, user_data voidptr) !int`
- `(mut g TaskGroup) wait(mut wait_ctx bctx.Context) !GroupReport`
- `(mut g TaskGroup) cancel()`
- `(g &TaskGroup) report() GroupReport`
- `(g &TaskGroup) error_at(index int) ?GroupErrorEntry`
- `(mut g TaskGroup) destroy()`

## Key Invariants & Outcome Matrix

1. **Zero orphan threads & quiescence:** `Task[T].destroy()` cancels its child
   context and performs an unconditional private OS thread join; a canceled
   `Task[T].wait(wait_ctx)` does **not** join or consume the outcome (`user_data`
   stays live until outcome consumption or `destroy()`). `TaskGroup.wait(mut
   wait_ctx)` and `TaskGroup.destroy()` propagate cancellation and
   unconditionally join every spawned OS thread before returning (never holding
   the worker completion mutex across joins).
2. **Bounded concurrency:** At most `min(max_concurrency, max_tasks)` tasks in
   a `TaskGroup` execute `work` concurrently.
3. **Accounting & `ErrorPolicy` matrix:** Every spawned task finishes in
   exactly one bucket (`succeeded + failed + canceled == total`, where
   `canceled` counts errors with `.canceled` category or `bctx.err_canceled`/
   `err_canceled`).
   - `.fail_fast`: first non-cancel failure cancels the group scope
     immediately; after joining all children, `wait()` returns a structured
     error preserving `first_error_code` and `first_error_category` if
     `failed > 0`, else `err_canceled`/`err_deadline_exceeded` if canceled with
     zero failures, else `GroupReport`.
   - `.collect_all`: runs all tasks without canceling siblings on failure,
     records up to `max_errors` entries (`recorded_errors + dropped_errors ==
     failed`), and returns `err_group_failed` if `failed > 0`, else
     `err_canceled`/`err_deadline_exceeded` if externally canceled, else
     `GroupReport`. `report()` and `error_at()` remain readable until `destroy()`.
