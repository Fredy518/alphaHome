"""Run the pinned source release even in an isolated Python interpreter."""

from pathlib import Path
import sys

if __name__ == "__main__":
    if sys.stderr is None or sys.stdout is None:
        import os

        sink = open(os.devnull, "w", encoding="utf8")
        sys.stderr = sys.stderr or sink
        sys.stdout = sys.stdout or sink
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from alphahome.governance.operation import main

    raise SystemExit(main())
