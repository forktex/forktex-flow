# Changelog

All notable changes to `forktex-flow` are documented here. This project follows
[Semantic Versioning](https://semver.org/).

## [Unreleased]

## [1.1.0] — 2026-12-04

- **Breaking for schedules switched by hand: a pipeline's `enabled=` now switches its schedule on every deploy**, as `cron=` already did. It used to be read only when the schedule row was first written, so a schedule declared `enabled=False` could be running, or one declared `enabled=True` stopped, with nothing in the code saying so. **Before upgrading, make each `enabled=` say what should run in that environment**: a schedule switched on by hand and declared `enabled=False` is switched off by the first deploy on 1.1.
- Turning a schedule on counts its next fire time from now, so it does not fire for a time it missed while off.
- A changed `cron=` moves the next fire time; it used to keep the one computed from the old expression, so a yearly schedule changed to every five minutes stayed silent until the year turned. A fire already due is kept.
- Dropping `cron=` from a pipeline removes its schedule; it used to keep firing.
- `await flow.schedules()` reads schedules as the new `ScheduleInfo`, and `await flow.unschedule(key)` removes the schedule of a pipeline no code declares any more. Nothing about schedules needs SQL against the `forktex_flow` schema.
- Every process declaring a pipeline writes its schedule when it starts, the last to start winning: declare it identically everywhere, since a declaration without `cron=` removes the schedule.
- A schedule row left by 1.0 with a next fire time computed from an older cron is corrected by the first deploy on 1.1.

## [1.0.1] — 2026-11-18

No module changed; the package's code is the same as 1.0.0.

- The README opens with the forktex-flow banner, and its links are absolute, so they work on PyPI.
- The repository is bound to FSD 1.0 in `fsd.toml`, which replaces the Makefile: the gate is `fsd assurance`, `fsd security` and `fsd documentation`, and `fsd tag` then `fsd publish` release a version only from a clean, tagged commit with a dated changelog section.
- The lock file is refreshed; the tests pass against the newest versions of every dependency.

## [1.0.0] — 2026-11-03

First release. Requires Python 3.14, PostgreSQL 14+, `forktex>=1.0,<2`, SQLAlchemy 2.1, asyncpg 0.32, pydantic 2.14 and croniter 6.2 or newer.

- One engine for process definitions: `startEvent`, `serviceTask`, `userTask`, `exclusiveGateway`, `callActivity`, `adHocSubProcess` and `endEvent`, joined by sequence flows, stored versioned per namespace.
- `flow.pipeline(key, steps=[...], state=, cron=)` compiles to a definition; `step(...)` sets a step's name, retry policy and JSON Logic condition; `flow.deploy()` takes a `ProcessModel`, its JSON, or BPMN 2.0 XML.
- Every step and handler is `async def name(ctx, state)`, checked at declaration; a pydantic `state=` is validated at `start()` and handed to each step; steps return only what changed.
- A pipeline's steps have private task types (`<key>:<name>`) that no other definition may use; `@flow.handler` task types serve every namespace.
- Handlers registered per `Flow` by task type; every driving `Flow` claims the jobs it can run, and one elected leader fires schedules and reclaims stalled jobs.
- Gateway conditions in JSON Logic, checked at deploy.
- User tasks completed with `flow.complete_task()`; call activities with parent/child lineage; ad-hoc subprocesses driven by a decider, for agents.
- A process claims its next job as soon as it advances an instance; the leader warns about job types no process claims.
- At-least-once execution: retries with backoff, heartbeats, reclaim, cancellation that reaches running handlers and children, and a drain that hands running jobs back on shutdown.
- `DefinitionInfo.source` keeps what was deployed, BPMN XML verbatim.
- `WorkflowInstance` with `wait`, `refresh`, `stream`, `events`, `cancel`; `InstanceQuery` with keyset paging and summaries; `FlowExtension` lifecycle hooks.
- Testing helpers: `make_ctx`, `isolated_flow`, `run_to_completion`, `run_pending`.
