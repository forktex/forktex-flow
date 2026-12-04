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

"""``forktex_flow.__all__`` is the public surface semantic versioning covers. Changing it changes this set."""

from __future__ import annotations

import forktex_flow

PINNED = {
    "DEFAULT_NAMESPACE",
    "TERMINAL_STATUSES",
    "Activation",
    "AdHocDecision",
    "AdHocSubProcess",
    "CallActivity",
    "Ctx",
    "DefinitionInfo",
    "ElementRunInfo",
    "ElementStatus",
    "EndEvent",
    "ExclusiveGateway",
    "Flow",
    "FlowClosed",
    "FlowError",
    "FlowExtension",
    "InstanceEventInfo",
    "InstanceInfo",
    "InstancePage",
    "InstanceQuery",
    "InstanceStatus",
    "InstanceSummary",
    "ProcessModel",
    "RuntimeConfig",
    "ScheduleInfo",
    "SequenceFlow",
    "ServiceTask",
    "StartEvent",
    "StateNotSerialisable",
    "StepSpec",
    "UserTask",
    "WorkflowCancelled",
    "WorkflowFailed",
    "WorkflowInstance",
    "apply_migrations",
    "apply_state_update",
    "extract_reducers",
    "isolated_flow",
    "make_ctx",
    "parse_bpmn",
    "run_pending",
    "run_to_completion",
    "step",
}


def test_the_public_surface_is_exactly_the_pinned_set():
    assert set(forktex_flow.__all__) == PINNED
    assert len(forktex_flow.__all__) == len(PINNED)


def test_every_public_name_resolves():
    missing = [name for name in forktex_flow.__all__ if not hasattr(forktex_flow, name)]
    assert missing == []
