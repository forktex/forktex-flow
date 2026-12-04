# Copyright (C) 2026 FORKTEX S.R.L.
#
# SPDX-License-Identifier: AGPL-3.0-or-later OR LicenseRef-ForkTex-Commercial
#
# This file is part of ForkTex Flow.
#
# For commercial licensing -- including use in proprietary products, SaaS
# deployments, or any context where AGPL obligations cannot be met -- you
# MUST obtain a commercial license from FORKTEX S.R.L. (info@forktex.com).
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
# GNU Affero General Public License for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <https://www.gnu.org/licenses/>.

"""A pipeline's ``cron=`` and ``enabled=`` are the schedule: every deploy writes them, and dropping ``cron=`` removes
it. Turning a schedule on never fires it for a time it missed while off; a changed cron keeps a fire already due.
Only public names: a per-second cron (croniter's sixth field) stands in for waiting on the clock.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest
import sqlalchemy as sa
from forktex import iso
from forktex.error import ConflictError, NotFoundError

from forktex_flow import Flow, ScheduleInfo
from tests.conftest import FAST

EVERY_SECOND = "* * * * * *"
YEARLY = "0 0 1 1 *"


async def _prune(ctx, state):
    return {"pruned": True}


async def _deploy(url: str, schema: str, key: str, **declared) -> ScheduleInfo:
    async with Flow(url, schema=schema) as flow:
        flow.pipeline(key, steps=[_prune], **declared)
        await flow.init()
        stored = await _stored(flow, key)
    assert stored is not None
    return stored


async def _stored(flow: Flow, key: str) -> ScheduleInfo | None:
    return next((s for s in await flow.schedules() if s.key == key), None)


async def _overdue(info: ScheduleInfo) -> None:
    await asyncio.sleep(max(0.0, (info.next_fire_at - iso.now()).total_seconds()) + 0.1)


def _once_a_minute_in_two_seconds() -> str:
    """Due once, about two seconds from now, and not again for a minute."""
    return f"* * * * * {(iso.now() + timedelta(seconds=2)).second}"


async def _first_instance(flow: Flow, key: str):
    for _ in range(300):
        if (found := await flow.query().key(key).first()) is not None:
            return found
        await asyncio.sleep(0.02)
    raise AssertionError(f"{key} never fired")


@pytest.mark.asyncio
async def test_a_due_time_starts_exactly_one_instance_however_many_processes_drive(postgres_url_str, schema):
    cron = _once_a_minute_in_two_seconds()
    async with (
        Flow(postgres_url_str, schema=schema, config=FAST, drive=True) as one,
        Flow(postgres_url_str, schema=schema, config=FAST, drive=True) as two,
    ):
        for flow in (one, two):
            flow.pipeline("prune", cron=cron, steps=[_prune])
            await flow.init()
        done = await (await _first_instance(one, "prune")).wait(timeout=10)
        await asyncio.sleep(1.0)
        count = await one.query().key("prune").count()

    assert (done.status, done.triggered_by, done.variables) == ("completed", "schedule", {"pruned": True})
    assert count == 1


@pytest.mark.asyncio
async def test_a_disabled_schedule_does_not_fire(postgres_url_str, schema):
    async with Flow(postgres_url_str, schema=schema, config=FAST, drive=True) as flow:
        flow.pipeline("control", cron=_once_a_minute_in_two_seconds(), steps=[_prune])
        flow.pipeline("reap", cron=EVERY_SECOND, enabled=False, steps=[_prune])
        await flow.init()
        await _first_instance(flow, "control")  # the leader is firing schedules
        await asyncio.sleep(1.1)
        count = await flow.query().key("reap").count()
        stored = await _stored(flow, "reap")

    assert stored is not None
    assert (count, stored.enabled) == (0, False)


@pytest.mark.asyncio
async def test_a_redeploy_writes_enabled_both_ways(postgres_url_str, schema):
    first = await _deploy(postgres_url_str, schema, "sweep", cron=YEARLY, enabled=False)
    on = await _deploy(postgres_url_str, schema, "sweep", cron=YEARLY, enabled=True)
    off = await _deploy(postgres_url_str, schema, "sweep", cron=YEARLY, enabled=False)

    assert [first.enabled, on.enabled, off.enabled] == [False, True, False]


@pytest.mark.asyncio
async def test_turning_a_schedule_on_counts_from_now_not_from_a_time_it_missed(postgres_url_str, schema):
    off = await _deploy(postgres_url_str, schema, "digest", cron=EVERY_SECOND, enabled=False)
    await _overdue(off)
    before = iso.now()
    on = await _deploy(postgres_url_str, schema, "digest", cron=EVERY_SECOND, enabled=True)

    assert on.enabled is True
    assert on.next_fire_at > before > off.next_fire_at


@pytest.mark.asyncio
async def test_a_changed_cron_moves_the_next_fire_time(postgres_url_str, schema):
    yearly = await _deploy(postgres_url_str, schema, "tick", cron=YEARLY)
    often = await _deploy(postgres_url_str, schema, "tick", cron="*/5 * * * *")

    assert often.cron == "*/5 * * * *"
    assert often.next_fire_at < yearly.next_fire_at
    assert often.next_fire_at <= iso.now() + timedelta(minutes=5)


@pytest.mark.asyncio
async def test_a_redeploy_repairs_a_next_fire_time_left_from_an_older_cron(postgres_url_str, schema):
    await _deploy(postgres_url_str, schema, "tick", cron="*/5 * * * *")
    async with Flow(postgres_url_str, schema=schema) as flow, flow.transaction() as session:
        # What 1.0 left when only the cron column changed: a five-minute schedule waiting for New Year.
        await session.execute(
            sa.text(f'UPDATE "{schema}".schedule SET next_fire_at = :at'), {"at": iso.now() + timedelta(days=300)}
        )
    repaired = await _deploy(postgres_url_str, schema, "tick", cron="*/5 * * * *")

    assert repaired.next_fire_at <= iso.now() + timedelta(minutes=5)


@pytest.mark.asyncio
async def test_a_changed_cron_keeps_a_fire_already_due(postgres_url_str, schema):
    due = await _deploy(postgres_url_str, schema, "nightly", cron=EVERY_SECOND)
    await _overdue(due)
    changed = await _deploy(postgres_url_str, schema, "nightly", cron=YEARLY)

    assert changed.cron == YEARLY
    assert changed.next_fire_at == due.next_fire_at


@pytest.mark.asyncio
async def test_an_unchanged_redeploy_keeps_the_next_fire_time(postgres_url_str, schema):
    due = await _deploy(postgres_url_str, schema, "nightly", cron=EVERY_SECOND)
    await _overdue(due)
    again = await _deploy(postgres_url_str, schema, "nightly", cron=EVERY_SECOND)

    assert again == due


@pytest.mark.asyncio
async def test_dropping_cron_removes_the_schedule(postgres_url_str, schema):
    await _deploy(postgres_url_str, schema, "report", cron=YEARLY)
    async with Flow(postgres_url_str, schema=schema) as flow:
        flow.pipeline("report", steps=[_prune])
        await flow.init()
        assert await flow.schedules() == []


@pytest.mark.asyncio
async def test_schedules_lists_by_key_and_reads_without_deploying(postgres_url_str, schema):
    await _deploy(postgres_url_str, schema, "b.second", cron="0 4 * * *", enabled=False)
    await _deploy(postgres_url_str, schema, "a.first", cron="0 3 * * *")
    reader = Flow(postgres_url_str, schema=schema)
    reader.pipeline("c.undeployed", cron="0 5 * * *", steps=[_prune])
    try:
        listed = await reader.schedules()
    finally:
        await reader.close()

    assert [(s.key, s.cron, s.enabled, s.last_fired_at) for s in listed] == [
        ("a.first", "0 3 * * *", True, None),
        ("b.second", "0 4 * * *", False, None),
    ]


@pytest.mark.asyncio
async def test_unschedule_removes_a_schedule_no_code_declares(postgres_url_str, schema):
    await _deploy(postgres_url_str, schema, "retired", cron=YEARLY)
    async with Flow(postgres_url_str, schema=schema) as flow:
        removed = await flow.unschedule("retired")
        remaining = await flow.schedules()
        with pytest.raises(NotFoundError):
            await flow.unschedule("retired")

    assert (removed.key, removed.cron, remaining) == ("retired", YEARLY, [])


@pytest.mark.asyncio
async def test_unschedule_refuses_a_schedule_this_flow_declares(postgres_url_str, schema):
    async with Flow(postgres_url_str, schema=schema) as flow:
        flow.pipeline("live", cron=YEARLY, steps=[_prune])
        await flow.init()
        with pytest.raises(ConflictError):
            await flow.unschedule("live")
        still = await _stored(flow, "live")

    assert still is not None
    assert still.cron == YEARLY
