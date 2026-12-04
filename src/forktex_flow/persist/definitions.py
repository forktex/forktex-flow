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


from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING
from uuid import UUID

import sqlalchemy as sa
from croniter import croniter
from forktex.database import advisory_key, xact_lock

from forktex_flow.domain.types import DefinitionInfo
from forktex_flow.persist.mappers import to_definition_info
from forktex_flow.persist.models import Definition, Schedule

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession

    from forktex_flow.domain.process import ProcessModel

__all__ = ["by_id", "delete_schedule", "deploy", "find", "list_schedules", "sync_schedule"]


async def deploy(
    session: AsyncSession,
    model: ProcessModel,
    *,
    schema: str,
    namespace: str,
    source: str,
) -> tuple[DefinitionInfo, bool]:
    await xact_lock(session, advisory_key(schema, "deploy", namespace, model.key))
    checksum = model.checksum()
    existing = await session.scalar(
        sa.select(Definition).where(
            Definition.namespace == namespace, Definition.key == model.key, Definition.checksum == checksum
        )
    )
    if existing is not None:
        return to_definition_info(existing), False
    latest = await session.scalar(
        sa.select(sa.func.max(Definition.version)).where(Definition.namespace == namespace, Definition.key == model.key)
    )
    row = Definition(
        namespace=namespace,
        key=model.key,
        version=(latest or 0) + 1,
        checksum=checksum,
        model=model.model_dump(mode="json", exclude_none=True),
        source=source,
    )
    session.add(row)
    await session.flush()
    await session.refresh(row)
    return to_definition_info(row), True


async def find(session: AsyncSession, namespace: str, key: str, version: int | None = None) -> DefinitionInfo | None:
    statement = sa.select(Definition).where(Definition.namespace == namespace, Definition.key == key)
    if version is not None:
        statement = statement.where(Definition.version == version)
    row = await session.scalar(statement.order_by(Definition.version.desc()).limit(1))
    return None if row is None else to_definition_info(row)


async def by_id(session: AsyncSession, definition_id: UUID) -> DefinitionInfo | None:
    row = await session.get(Definition, definition_id)
    return None if row is None else to_definition_info(row)


async def sync_schedule(
    session: AsyncSession, namespace: str, key: str, *, cron: str | None, enabled: bool, now: datetime
) -> None:
    # Callers hold the key's deploy lock, so nothing inserts or deletes the row between these statements.
    row = await session.get(Schedule, (namespace, key), with_for_update=True, populate_existing=True)
    if cron is None:
        if row is not None:
            await session.delete(row)
            await session.flush()
        return
    if row is None:
        session.add(
            Schedule(namespace=namespace, key=key, cron=cron, enabled=enabled, next_fire_at=_next_fire(cron, now))
        )
        await session.flush()
        return
    # A fire already due is kept; any other next fire is recomputed, which also repairs rows whose cron
    # changed under 1.0 without moving their next fire.
    if not (row.enabled and row.next_fire_at <= now):
        row.next_fire_at = _next_fire(cron, now)
    row.cron, row.enabled = cron, enabled
    await session.flush()


async def list_schedules(session: AsyncSession, namespace: str) -> list[Schedule]:
    return list(
        await session.scalars(sa.select(Schedule).where(Schedule.namespace == namespace).order_by(Schedule.key))
    )


async def delete_schedule(session: AsyncSession, namespace: str, key: str, *, schema: str) -> Schedule | None:
    await xact_lock(session, advisory_key(schema, "deploy", namespace, key))
    row = await session.get(Schedule, (namespace, key), with_for_update=True)
    if row is not None:
        await session.delete(row)
        await session.flush()
    return row


def _next_fire(cron: str, now: datetime) -> datetime:
    return croniter(cron, now).get_next(datetime)
