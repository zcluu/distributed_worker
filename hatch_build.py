"""Bundle the built Web console into the wheel and sdist when it exists.

``web/dist`` is a build artifact and is absent from a fresh checkout, so a
hard ``force-include`` makes ``pip install`` fail before the console has been
built. This hook adds the assets only when ``web/dist/index.html`` is present;
otherwise the package ships without a console and the API serves only routes.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from hatchling.builders.hooks.plugin.interface import BuildHookInterface

STATIC_TARGET = "distributed_worker/api/static"


class WebConsoleBuildHook(BuildHookInterface):
    PLUGIN_NAME = "web-console"

    def initialize(self, version: str, build_data: dict[str, Any]) -> None:
        del version
        if self.target_name != "wheel":
            return
        dist = Path(self.root) / "web" / "dist"
        if not (dist / "index.html").is_file():
            return
        force_include = build_data.setdefault("force_include", {})
        force_include[str(dist)] = STATIC_TARGET
