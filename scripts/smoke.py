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

"""Install the built wheel into a throwaway environment and run a real workflow from it.

The only check that exercises the packaged artifact: the .sql migrations must ship
in the wheel, and the runner must find them there. Needs Docker.
"""

from __future__ import annotations

import subprocess
import sys
import tempfile
import venv
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def main() -> int:
    wheels = list((ROOT / "dist").glob("forktex_flow-*-py3-none-any.whl"))
    if len(wheels) != 1:
        print(f"smoke: expected one wheel in dist/, found {len(wheels)} — run `fsd build`", file=sys.stderr)
        return 1
    wheel = wheels[0]
    with tempfile.TemporaryDirectory() as tmp:
        env = Path(tmp) / "env"
        venv.create(env, with_pip=True)
        python = env / ("Scripts" if sys.platform == "win32" else "bin") / "python"
        subprocess.run([python, "-m", "pip", "install", "-q", str(wheel), "testcontainers[postgres]>=4.15"], check=True)
        subprocess.run([python, "-c", "import forktex_flow; assert forktex_flow.__all__"], check=True, cwd=tmp)
        subprocess.run([python, str(ROOT / "scripts" / "wheel_smoke.py")], check=True, cwd=tmp)
    print(f"smoke: {wheel.name} installs and runs a workflow on its packaged migrations")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
