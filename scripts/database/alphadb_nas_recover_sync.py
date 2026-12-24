"""Retired recovery entry point. Never attach a new slot to an old snapshot."""

import sys


def main() -> int:
    print(
        "旧 NAS 恢复流程已停用，无法证明旧快照与新复制槽的一致性。"
        "请先核查备份和目标库，再按审核后的并行基线重建流程处理。",
        file=sys.stderr,
    )
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
