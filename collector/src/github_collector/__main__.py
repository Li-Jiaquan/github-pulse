"""Allow running via `python -m github_collector`."""

from __future__ import annotations

import sys

from github_collector.cli import main

if __name__ == "__main__":
    sys.exit(main())
