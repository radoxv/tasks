module main

import drift_v
import tasks.resilience
import base.clock as bclock
import base.context as bctx
import base.errors
import base.resources
import time
import x.json2

fn retry_pred_true(_ IError, _ voidptr) bool {
	return true
}

fn retry_pred_false(_ IError, _ voidptr) bool {
	return false
}

fn retry_op_succeed_after(mut ctx bctx.Context, attempt int, user_data voidptr) !int {
	_ = ctx
	fail_until := unsafe { &int(user_data) }
	if attempt <= *fail_until {
		return errors.new_literal(91001, .unavailable, 'transient error')
	}
	return 99
}

fn retry_op_fail_code(mut ctx bctx.Context, attempt int, user_data voidptr) !int {
	_ = ctx
	_ = attempt
	code := unsafe { &int(user_data) }
	return errors.new_literal(*code, .conflict, 'non-retryable error')
}

fn retry_op_always_fail(mut ctx bctx.Context, attempt int, _ voidptr) !int {
	_ = ctx
	_ = attempt
	return errors.new_literal(91002, .unavailable, 'always failing')
}

fn run_resilience_case(mut ctx drift_v.DriftContext, case_id string) ! {
	op := ctx.when_str(case_id, 'operation')!
	mut ok := true
	mut err_code := ''
	mut category := ''
	mut int_out := i64(0)
	mut int_sec := i64(0)
	mut bool_out := false
	mut bool_sec := false

	mut bg := bctx.background()

	match op {
		'retry_unset_idempotency' {
			max_att := int(ctx.when_int(case_id, 'int_limit')!)
			policy := resilience.RetryPolicy{
				max_attempts:  max_att
				base_delay_ns: 1
				max_delay_ns:  10
				backoff:       .fixed
				jitter:        .none
				idempotency:   .unset
				clock:         bctx.system_monotonic_source()
				poll_step:     time.millisecond
			}
			mut stats := resilience.RetryStats{}
			if _ := resilience.retry_run[int](mut bg, policy, retry_pred_true, unsafe { nil },
				retry_op_always_fail, unsafe { nil }, mut &stats) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'retry_succeed_third' {
			max_att := int(ctx.when_int(case_id, 'int_limit')!)
			mut fail_until := int(ctx.when_int(case_id, 'int_input')!)
			policy := resilience.RetryPolicy{
				max_attempts:  max_att
				base_delay_ns: 1000
				max_delay_ns:  10000
				backoff:       .exponential
				jitter:        .equal
				seed:          42
				idempotency:   .idempotent_only
				clock:         bctx.system_monotonic_source()
				poll_step:     time.millisecond
			}
			d1, n1 := resilience.compute_backoff_ns(policy, 1, policy.seed)!
			d2, n2 := resilience.compute_backoff_ns(policy, 1, policy.seed)!
			d3, _ := resilience.compute_backoff_ns(policy, 2, n1)!
			bool_out = d1 == d2 && n1 == n2 && d1 >= 500 && d1 <= 1000 && d3 >= 1000
				&& d3 <= 2000 && d1 != d3
			mut stats := resilience.RetryStats{}
			outcome := resilience.retry_run[int](mut bg, policy, retry_pred_true, unsafe { nil },
				retry_op_succeed_after, voidptr(&fail_until), mut &stats)!
			int_out = i64(outcome.attempts)
			int_sec = i64(outcome.value)
		}
		'retry_non_retryable' {
			max_att := int(ctx.when_int(case_id, 'int_limit')!)
			mut code_in := int(ctx.when_int(case_id, 'int_input')!)
			policy := resilience.RetryPolicy{
				max_attempts:  max_att
				base_delay_ns: 1000
				max_delay_ns:  10000
				backoff:       .fixed
				jitter:        .none
				idempotency:   .idempotent_only
				clock:         bctx.system_monotonic_source()
				poll_step:     time.millisecond
			}
			mut stats := resilience.RetryStats{}
			if _ := resilience.retry_run[int](mut bg, policy, retry_pred_false, unsafe { nil },
				retry_op_fail_code, voidptr(&code_in), mut &stats) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			int_out = i64(stats.attempts)
		}
		'retry_budget_exhausted' {
			max_att := int(ctx.when_int(case_id, 'int_limit')!)
			budget_cap := u64(ctx.when_int(case_id, 'int_arg')!)
			mut budget := resources.new_quota(resources.finite_limit(budget_cap))!
			policy := resilience.RetryPolicy{
				max_attempts:  max_att
				base_delay_ns: 1000
				max_delay_ns:  10000
				backoff:       .fixed
				jitter:        .none
				idempotency:   .idempotent_only
				clock:         bctx.system_monotonic_source()
				poll_step:     time.millisecond
			}
			mut stats := resilience.RetryStats{}
			if _ := resilience.retry_run_with_budget[int](mut bg, policy, mut budget, retry_pred_true,
				unsafe { nil }, retry_op_always_fail, unsafe { nil }, mut &stats) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			int_out = i64(stats.attempts)
		}
		'breaker_zero_uninitialized' {
			mut b := resilience.Breaker{}
			if _ := b.allow() {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'breaker_lifecycle' {
			fail_thresh := u32(ctx.when_int(case_id, 'int_limit')!)
			open_ms := u64(ctx.when_int(case_id, 'int_arg')!)
			wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual)!
			mut mc := bclock.new_manual_clock(wall, 0)!
			defer {
				mc.destroy()
			}
			src := mc.monotonic_source()!
			mut b := resilience.new_breaker(resilience.BreakerConfig{
				failure_threshold:    fail_thresh
				success_threshold:    1
				open_duration_ns:     open_ms * u64(time.millisecond)
				half_open_max_probes: 1
				probe_timeout_ns:     open_ms * u64(time.millisecond)
				clock:                src
			})!
			defer {
				b.destroy()
			}
			for _ in 0 .. fail_thresh {
				mut p := b.allow()!
				b.record_failure(mut p)!
			}
			bool_out = b.state() == .open
			mc.advance(open_ms * u64(time.millisecond))!
			mut hp := b.allow()!
			bool_sec = b.state() == .half_open
			b.record_success(mut hp)!
			int_out = i64(b.stats().total_trips)
		}
		'breaker_half_open_reopen' {
			fail_thresh := u32(ctx.when_int(case_id, 'int_limit')!)
			open_ms := u64(ctx.when_int(case_id, 'int_arg')!)
			wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual)!
			mut mc := bclock.new_manual_clock(wall, 0)!
			defer {
				mc.destroy()
			}
			src := mc.monotonic_source()!
			mut b := resilience.new_breaker(resilience.BreakerConfig{
				failure_threshold:    fail_thresh
				success_threshold:    1
				open_duration_ns:     open_ms * u64(time.millisecond)
				half_open_max_probes: 1
				probe_timeout_ns:     open_ms * u64(time.millisecond)
				clock:                src
			})!
			defer {
				b.destroy()
			}
			for _ in 0 .. fail_thresh {
				mut p := b.allow()!
				b.record_failure(mut p)!
			}
			mc.advance(open_ms * u64(time.millisecond))!
			mut p1 := b.allow()!
			if _ := b.allow() {
			} else {
				bool_out = errors.code_of(err) == resilience.err_circuit_open
				errors.destroy_error(err)
			}
			b.record_failure(mut p1)!
			if _ := b.allow() {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'breaker_double_probe' {
			mut b := resilience.new_breaker(resilience.BreakerConfig{
				failure_threshold:    2
				success_threshold:    1
				open_duration_ns:     100 * u64(time.millisecond)
				half_open_max_probes: 1
				probe_timeout_ns:     100 * u64(time.millisecond)
				clock:                bctx.system_monotonic_source()
			})!
			defer {
				b.destroy()
			}
			mut p := b.allow()!
			b.record_success(mut p)!
			if _ := b.record_success(mut p) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'limiter_refill' {
			burst := u64(ctx.when_int(case_id, 'int_limit')!)
			rate := u64(ctx.when_int(case_id, 'int_arg')!)
			wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual)!
			mut mc := bclock.new_manual_clock(wall, 0)!
			defer {
				mc.destroy()
			}
			src := mc.monotonic_source()!
			mut l := resilience.new_limiter(resilience.LimiterConfig{
				rate_per_sec: rate
				burst:        burst
				clock:        src
				poll_step:    time.millisecond
			})!
			defer {
				l.destroy()
			}
			_ = l.try_acquire(burst)!
			bool_out = l.try_acquire(1)!
			mc.advance(200 * u64(time.millisecond))!
			int_out = i64(l.available())
			bool_sec = l.try_acquire(u64(int_out))!
		}
		'bulkhead_bounds_and_release' {
			max_conc := int(ctx.when_int(case_id, 'int_limit')!)
			max_wait := int(ctx.when_int(case_id, 'int_arg')!)
			mut bh := resilience.new_bulkhead(resilience.BulkheadConfig{
				max_concurrent: max_conc
				max_waiters:    max_wait
				max_callbacks:  4
			})!
			defer {
				bh.destroy()
			}
			mut permits := []resilience.BulkheadPermit{cap: max_conc}
			defer {
				for mut p in permits {
					p.release()
				}
				unsafe { permits.free() }
			}
			for _ in 0 .. max_conc {
				p := bh.acquire(mut bg)!
				permits << p
			}
			if mut p_extra := bh.acquire(mut bg) {
				p_extra.release()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			for mut p in permits {
				p.release()
			}
			int_out = i64(bh.in_use())
			mut p_new, got := bh.try_acquire()!
			bool_out = got
			p_new.release()
		}
		else {
			return error('unsupported operation: ${op}')
		}
	}

	mut obs_map := map[string]json2.Any{}
	obs_map['ok'] = json2.Any(ok)
	obs_map['error_code'] = json2.Any(err_code)
	obs_map['category'] = json2.Any(category)
	obs_map['int_output'] = json2.Any(int_out)
	obs_map['int_secondary'] = json2.Any(int_sec)
	obs_map['bool_output'] = json2.Any(bool_out)
	obs_map['bool_secondary'] = json2.Any(bool_sec)
	obs := json2.Any(obs_map).json_str()
	defer {
		unsafe {
			obs.free()
			if err_code != '' {
				err_code.free()
			}
		}
	}
	ctx.check_projection(case_id, obs)!
	if !ctx.in_mutation {
		payload := json2.decode[json2.Any](obs)!
		ctx.record_observation_with_writes(case_id, payload, []string{})
	}
}

fn test_tasks_resilience_contract() ! {
	cases := [
		'retry-unset-idempotency-rejected',
		'retry-succeeds-within-attempts-with-deterministic-backoff',
		'retry-non-retryable-foreign-error-stops-immediately',
		'retry-budget-exhausted-stops-retries',
		'breaker-zero-value-uninitialized-rejected',
		'breaker-closed-to-open-to-half-open-to-closed',
		'breaker-half-open-failure-reopens-and-rejects-excess-probes',
		'breaker-double-record-probe-rejected',
		'limiter-burst-exhaust-and-monotonic-refill',
		'bulkhead-bounded-concurrency-waiter-cap-and-release-on-error',
	]
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'tasks-resilience'
		test:     'tools.drift.tests.tasks_resilience_drift_test#test_tasks_resilience_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			run_resilience_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
