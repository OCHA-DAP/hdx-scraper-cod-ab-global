"""Entry point that re-launches with uv if not already in a virtual environment."""

import runpy
import subprocess
import sys

# Guarded: macOS spawn workers re-import this file and must not start a pipeline.
if __name__ == "__main__":
    if sys.prefix == sys.base_prefix:
        sys.exit(subprocess.call(["uv", "run", __file__, *sys.argv[1:]]))

    runpy.run_module("hdx.scraper.cod_ab_global", run_name="__main__")
