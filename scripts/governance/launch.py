"""Run the pinned source release even in an isolated Python interpreter."""

from pathlib import Path
import sys

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from alphahome.governance.operation import main

    raise SystemExit(main())
