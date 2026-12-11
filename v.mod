Module {
	name: 'tasks'
	description: 'Explicit-lifetime V concurrency, I/O, and resilience library: structured TaskGroup/Task/Scope, bounded worker pools, Chase-Lev work-stealing scheduler, cancelable byte I/O, epoll/portable reactor, supervised actors, timing-wheel and calendar scheduling, and retry/circuit-breaker/rate-limit/bulkhead primitives'
	version: '0.1.1'
	license: 'MIT'
	author: 'Lukasz Radkiewicz'
	repo_url: 'https://github.com/radoxv/tasks'
	repo_branch: 'main'
	dependencies: ['https://github.com/radoxv/base', 'https://github.com/radoxv/memory', 'https://github.com/radoxv/collections']
}
