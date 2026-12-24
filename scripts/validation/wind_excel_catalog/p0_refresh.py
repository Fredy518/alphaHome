"""Read existing data for one group and date. No new request without --budget."""

import argparse
from pathlib import Path

import wind_excel as wind


def main():
    p = argparse.ArgumentParser(description="Wind 单组快照。先读本地数据，预算默认零。")
    p.add_argument(
        "group", choices=["bond_risk", "global_value", "credit_curve", "macro_month"]
    )
    p.add_argument("date", help="日频为共同交易日，月频为自然月末，使用 YYYY-MM-DD")
    p.add_argument("--folder", type=Path, default=Path(__file__).resolve().parent)
    p.add_argument("--budget", type=int, default=0, help="本次允许请求的最大单值数量")
    args = p.parse_args()
    plan = wind.snapshot_plan(args.group, args.date)
    print(
        f"{plan['api']} / {plan['stamp']} / {plan['group']} / {plan['values']} 个单值"
    )
    print("  ".join(f"{v['code']} {v['field']}" for v in plan["cells"]))
    archive = args.folder / "Wind_P0.sqlite"
    if not archive.exists():
        p.error("请用 --folder 指定含 Wind_P0.sqlite 的采集目录，避免漏查历史。")
    try:
        result = wind.snapshot(
            args.group,
            args.date,
            cache_dir=args.folder / "cache",
            archive=archive,
            max_values=args.budget,
        )
    except (ValueError, wind.WindExcelError) as e:
        p.exit(1, str(e) + "\n")
    print(
        result[["date", "code", "field", "value", "unit", "observed_at"]].to_string(
            index=False
        )
    )


if __name__ == "__main__":
    main()
