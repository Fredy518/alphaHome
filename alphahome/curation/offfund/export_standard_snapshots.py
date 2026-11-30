import argparse
import json
import os
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd

from .config_loader import ROOT, load_json_config


CONFIG = load_json_config("snapshots/standard_snapshot_export.json")


def resolve_data_root() -> Path:
    raw = os.environ.get("OFFFUND_DATA_ROOT")
    if not raw:
        return ROOT / "research" / "offfund"
    path = Path(raw)
    if not path.is_absolute():
        path = ROOT / path
    return path.absolute()


DATA_ROOT = resolve_data_root()


def parse_args():
    parser = argparse.ArgumentParser(description="Export off-exchange standardized snapshot tables from frozen R0-R5 outputs.")
    parser.add_argument("--output-dir", default=None, help="Target pipeline run dir. Defaults to PIPELINE_RUN_DIR.")
    parser.add_argument("--snapshot-id", default=None, help="Snapshot id. Defaults to pipeline run dir name.")
    return parser.parse_args()


def resolve_source_path(relative_name: str) -> Path:
    path = ROOT / relative_name
    if os.environ.get("OFFFUND_DATA_ROOT"):
        normalized = relative_name.replace("\\", "/")
        prefix = "research/offfund/"
        if normalized.startswith(prefix):
            path = DATA_ROOT / normalized[len(prefix) :]
    return path


def format_source_path(path: Path) -> str:
    try:
        return str(path.relative_to(ROOT)).replace("\\", "/")
    except ValueError:
        return str(path)


def read_csv(relative_name: str) -> pd.DataFrame:
    return pd.read_csv(resolve_source_path(relative_name), encoding="utf-8-sig", low_memory=False)


def write_csv(df: pd.DataFrame, path: Path):
    df.to_csv(path, index=False, encoding="utf-8-sig")


def to_nullable_int(series: pd.Series) -> pd.Series:
    return pd.to_numeric(series, errors="coerce").astype("Int64")


def ensure_columns(df: pd.DataFrame, columns: list[str], default=None) -> pd.DataFrame:
    out = df.copy()
    for column in columns:
        if column not in out.columns:
            out[column] = default
    return out


def clean_task_key(value) -> str:
    if value is None or pd.isna(value):
        return ""
    text = str(value).strip()
    if text.lower() in {"", "nan", "none", "null"}:
        return ""
    return text


def make_review_task_ids(df: pd.DataFrame, prefix: str) -> pd.Series:
    base = []
    for idx, row in df.reset_index(drop=True).iterrows():
        key = clean_task_key(row.get("object_id"))
        if not key:
            fund_code = clean_task_key(row.get("master_fund_code"))
            key = f"fund_{fund_code}" if fund_code else ""
        if not key:
            label = clean_task_key(row.get("object_label"))
            key = f"label_{label}" if label else ""
        if not key:
            key = f"row_{idx + 1:05d}"
        base.append(f"{prefix}_{key}")
    series = pd.Series(base, index=df.index, dtype=object)
    duplicate_count = series.groupby(series).cumcount()
    duplicate_mask = series.duplicated(keep=False)
    series.loc[duplicate_mask] = series.loc[duplicate_mask] + "_" + (duplicate_count.loc[duplicate_mask] + 1).astype(str)
    return series


def build_fund_classification_snapshot(
    fund_universe: pd.DataFrame,
    classification_df: pd.DataFrame,
    snapshot_id: str,
    snapshot_date: str,
) -> pd.DataFrame:
    class_cols = [
        "master_fund_code",
        "fund_type",
        "benchmark",
        "r1_hard_class_lv1",
        "r1_hard_class_lv2",
        "r1_classification_status",
        "r1_classification_reason",
    ]
    merged = fund_universe.merge(classification_df[class_cols], on="master_fund_code", how="left")
    merged["snapshot_id"] = snapshot_id
    merged["as_of_date"] = snapshot_date
    merged["hard_class_lv1"] = merged["r1_hard_class_lv1"].fillna(merged["hard_class_lv1"])
    merged["hard_class_lv2"] = merged["r1_hard_class_lv2"].fillna(merged["hard_class_lv2"])
    merged["classification_reason"] = merged["r1_classification_reason"].fillna(merged["classification_evidence"])
    cols = [
        "snapshot_id",
        "as_of_date",
        "master_fund_id",
        "master_fund_code",
        "master_fund_name",
        "manager_name",
        "fund_family",
        "fund_type",
        "invest_type",
        "hard_class_lv1",
        "hard_class_lv2",
        "classification_status",
        "classification_reason",
        "benchmark",
        "sample_tier",
        "research_scope",
        "history_months",
        "data_complete_flag",
    ]
    return merged[cols].copy()


def build_fund_eligibility_snapshot(fund_universe: pd.DataFrame, snapshot_id: str, snapshot_date: str) -> pd.DataFrame:
    df = fund_universe.copy()
    df["snapshot_id"] = snapshot_id
    df["as_of_date"] = snapshot_date
    cols = [
        "snapshot_id",
        "as_of_date",
        "master_fund_id",
        "master_fund_code",
        "master_fund_name",
        "research_scope",
        "sample_tier",
        "eligibility_flag",
        "data_complete_flag",
        "subscription_status",
        "include_reason",
        "exclude_reason",
        "note",
    ]
    return df[cols].copy()


def build_cluster_object_snapshot(
    formal_df: pd.DataFrame,
    summary_df: pd.DataFrame,
    representative_df: pd.DataFrame,
    snapshot_id: str,
    score_date: str,
) -> pd.DataFrame:
    top1 = representative_df.loc[representative_df["rank_in_object"] == 1, [
        "object_id",
        "master_fund_id",
        "master_fund_code",
        "master_fund_name",
        "representative_score",
        "representative_type",
    ]].copy()
    cluster_scope_version = None
    if "cluster_scope_version" in formal_df.columns and not formal_df["cluster_scope_version"].dropna().empty:
        cluster_scope_version = formal_df["cluster_scope_version"].dropna().mode().iloc[0]

    merged = summary_df.copy()
    merged = ensure_columns(
        merged,
        [
            "risk_source_tag",
            "strategy_tag",
            "theme_tag",
            "tag_confidence",
            "tag_source",
            "tag_review_tier",
            "tag_review_priority",
            "tag_review_action",
            "tag_evidence_summary",
            "tag_review_reason",
        ],
    )
    merged["cluster_scope_version"] = cluster_scope_version
    merged["formal_scope_flag"] = 1
    merged["primary_method"] = merged["object_method"]
    merged["cluster_unit_key"] = merged["object_label"]
    merged["feature_ready_flag"] = 1
    merged["method_reason"] = None
    merged = merged.merge(top1, on="object_id", how="left")
    merged["snapshot_id"] = snapshot_id
    merged["score_date"] = score_date
    cols = [
        "snapshot_id",
        "score_date",
        "object_id",
        "object_label",
        "object_family",
        "object_subgroup",
        "risk_source_tag",
        "strategy_tag",
        "theme_tag",
        "tag_confidence",
        "tag_source",
        "tag_review_tier",
        "tag_review_priority",
        "tag_review_action",
        "tag_evidence_summary",
        "tag_review_reason",
        "object_method",
        "cluster_scope_version",
        "formal_scope_flag",
        "primary_method",
        "cluster_unit_key",
        "feature_ready_flag",
        "method_reason",
        "member_count",
        "return_member_count_1y",
        "return_member_count_3y",
        "within_corr_1y",
        "within_corr_3y",
        "drift_watch_flag",
        "confidence_level",
        "top1_top2_gap",
        "master_fund_id",
        "master_fund_code",
        "master_fund_name",
        "representative_score",
        "representative_type",
    ]
    out = merged[cols].copy()
    out = out.rename(
        columns={
            "master_fund_id": "representative_master_fund_id",
            "master_fund_code": "representative_master_fund_code",
            "master_fund_name": "representative_master_fund_name",
        }
    )
    return out


def build_representative_score_snapshot(
    representative_df: pd.DataFrame,
    snapshot_id: str,
    score_date: str,
) -> pd.DataFrame:
    df = representative_df.copy()
    df["snapshot_id"] = snapshot_id
    df["score_date"] = score_date
    cols = [
        "snapshot_id",
        "score_date",
        "object_id",
        "object_label",
        "object_family",
        "object_subgroup",
        "object_method",
        "master_fund_id",
        "master_fund_code",
        "master_fund_name",
        "manager_name",
        "representative_score",
        "rank_in_object",
        "representative_type",
        "confidence_level",
        "top1_top2_gap",
        "member_count",
        "corr_to_group_1y",
        "corr_to_group_3y",
        "te_to_group_1y",
        "te_to_group_3y",
        "within_corr_1y",
        "within_corr_3y",
        "drift_watch_flag",
    ]
    return df[cols].copy()


def build_master_fund_score_snapshot(
    detail_df: pd.DataFrame,
    summary_df: pd.DataFrame,
    snapshot_id: str,
    score_date: str,
) -> pd.DataFrame:
    detail_df = ensure_columns(
        detail_df,
        [
            "risk_source_tag",
            "strategy_tag",
            "theme_tag",
            "tag_confidence",
            "tag_source",
            "tag_review_tier",
            "tag_review_priority",
            "tag_review_action",
            "tag_evidence_summary",
            "tag_review_reason",
            "score_template_variant",
            "selection_template_reason",
        ],
    )
    merged = detail_df.merge(
        summary_df[["object_id", "group_confidence", "keep_rule"]],
        on="object_id",
        how="left",
        suffixes=("", "_summary"),
    )
    merged["snapshot_id"] = snapshot_id
    merged["score_date"] = score_date
    merged["keep_rule"] = merged["keep_rule_summary"].fillna(merged["keep_rule"])
    merged["aum_score"] = merged["aum_piecewise_score"]
    cols = [
        "snapshot_id",
        "score_date",
        "object_id",
        "object_label",
        "object_family",
        "object_subgroup",
        "risk_source_tag",
        "strategy_tag",
        "theme_tag",
        "tag_confidence",
        "tag_source",
        "tag_review_tier",
        "tag_review_priority",
        "tag_review_action",
        "tag_evidence_summary",
        "tag_review_reason",
        "score_template_variant",
        "selection_template_reason",
        "master_fund_id",
        "master_fund_code",
        "master_fund_name",
        "manager_name",
        "master_fund_score",
        "rank_in_group",
        "keep_flag",
        "keep_rule",
        "group_confidence",
        "performance_score",
        "performance_short_score",
        "drawdown_score",
        "manager_score",
        "fee_score",
        "aum_score",
        "history_score",
        "benchmark_relative_score",
        "peer_relative_score",
        "relative_performance_score",
        "style_stability_score",
        "migration_path_score",
        "family_tiebreak_score",
    ]
    return merged[cols].copy()


def build_share_class_recommendation_snapshot(
    share_df: pd.DataFrame,
    snapshot_id: str,
    snapshot_date: str,
) -> pd.DataFrame:
    df = ensure_columns(
        share_df,
        [
            "estimated_holding_cost_bps",
            "cost_model_status",
            "cost_model_reason",
            "annual_fee_bps",
            "purchase_fee_bps",
            "redemption_fee_bps",
            "fee_snapshot_date",
            "cost_model_source",
        ],
    )
    df["snapshot_id"] = snapshot_id
    df["snapshot_date"] = snapshot_date
    cols = [
        "snapshot_id",
        "snapshot_date",
        "holding_scenario",
        "recommended_share_code",
        "recommended_share_name",
        "recommended_share_type",
        "backup_share_code",
        "backup_share_name",
        "backup_share_type",
        "share_selection_confidence",
        "share_selection_rule",
        "estimated_holding_cost_bps",
        "cost_model_status",
        "cost_model_reason",
        "annual_fee_bps",
        "purchase_fee_bps",
        "redemption_fee_bps",
        "fee_snapshot_date",
        "cost_model_source",
        "master_fund_id",
        "master_fund_code",
        "master_fund_name",
        "object_id",
        "object_label",
        "object_family",
        "object_subgroup",
        "keep_rule",
        "rank_in_group",
    ]
    out = df[cols].copy()
    out["rank_in_group"] = to_nullable_int(out["rank_in_group"])
    return out


def build_pool_membership_history(
    membership_df: pd.DataFrame,
    snapshot_id: str,
    snapshot_date: str,
) -> pd.DataFrame:
    df = ensure_columns(membership_df, ["risk_source_tag", "strategy_tag", "theme_tag"])
    df["snapshot_id"] = snapshot_id
    df["snapshot_date"] = snapshot_date
    cols = [
        "snapshot_id",
        "snapshot_date",
        "pool_name",
        "member_status",
        "object_id",
        "object_label",
        "object_family",
        "object_subgroup",
        "risk_source_tag",
        "strategy_tag",
        "theme_tag",
        "master_fund_code",
        "master_fund_name",
        "recommended_share_code",
        "recommended_share_name",
        "holding_scenario",
        "backup_share_code",
        "backup_share_name",
        "keep_rule",
        "rank_in_group",
        "selection_reason",
    ]
    out = df[cols].copy()
    out["rank_in_group"] = to_nullable_int(out["rank_in_group"])
    return out


def build_review_task(
    r3_low_df: pd.DataFrame,
    r4_low_df: pd.DataFrame,
    summary_df: pd.DataFrame,
    snapshot_id: str,
    snapshot_date: str,
) -> pd.DataFrame:
    subgroup_map = summary_df[["object_id", "object_subgroup"]].drop_duplicates()

    r3_tasks = ensure_columns(r3_low_df, ["master_fund_code", "master_fund_name"]).merge(subgroup_map, on="object_id", how="left").copy()
    r3_tasks["snapshot_id"] = snapshot_id
    r3_tasks["snapshot_date"] = snapshot_date
    r3_tasks["task_id"] = make_review_task_ids(r3_tasks, "r3")
    r3_tasks["task_type"] = "object_cluster_review"
    r3_tasks["task_status"] = "open"
    r3_tasks["priority"] = "high"
    r3_tasks["source_stage"] = "r3"
    r3_tasks["master_fund_code"] = r3_tasks["master_fund_code"].map(clean_task_key).replace("", None)
    r3_tasks["master_fund_name"] = r3_tasks["master_fund_name"].map(clean_task_key).replace("", None)
    r3_tasks["review_reason"] = r3_tasks["reason"]

    r4_tasks = r4_low_df.merge(subgroup_map, on="object_id", how="left").copy()
    r4_tasks["snapshot_id"] = snapshot_id
    r4_tasks["snapshot_date"] = snapshot_date
    r4_tasks["task_id"] = make_review_task_ids(r4_tasks, "r4")
    r4_tasks["task_type"] = "master_score_review"
    r4_tasks["task_status"] = "open"
    r4_tasks["priority"] = "high"
    r4_tasks["source_stage"] = "r4"
    r4_tasks["master_fund_code"] = None
    r4_tasks["master_fund_name"] = None
    r4_tasks["confidence_level"] = r4_tasks["r3_confidence_level"]
    r4_tasks["review_reason"] = r4_tasks["reason"]

    cols = [
        "snapshot_id",
        "task_id",
        "snapshot_date",
        "task_type",
        "task_status",
        "priority",
        "source_stage",
        "object_id",
        "object_label",
        "object_family",
        "object_subgroup",
        "master_fund_code",
        "master_fund_name",
        "confidence_level",
        "review_reason",
    ]
    return pd.concat([r3_tasks[cols].copy(), r4_tasks[cols].copy()], ignore_index=True)


def main():
    args = parse_args()
    output_root = Path(args.output_dir or os.environ["PIPELINE_RUN_DIR"])
    snapshot_id = args.snapshot_id or os.environ.get("PIPELINE_RUN_LABEL") or output_root.name
    snapshot_dir = output_root / "snapshots"
    snapshot_dir.mkdir(parents=True, exist_ok=True)

    source = CONFIG["source_files"]
    resolved_source = {key: format_source_path(resolve_source_path(value)) for key, value in source.items()}
    outputs = CONFIG["output_files"]
    snapshot_date = os.environ["OFFFUND_SNAPSHOT_DATE"]
    score_date = os.environ["OFFFUND_SCORE_END"]

    fund_universe = read_csv(source["fund_universe"])
    classification_df = read_csv(source["classification"])
    cluster_object_df = read_csv(source["cluster_object"])
    r3_summary = read_csv(source["r3_summary"])
    r3_representative = read_csv(source["r3_representative"])
    r3_low_confidence = read_csv(source["r3_low_confidence"])
    r4_detail = read_csv(source["r4_detail"])
    r4_summary = read_csv(source["r4_summary"])
    r4_low_confidence = read_csv(source["r4_low_confidence"])
    r5_share_recommendation = read_csv(source["r5_share_recommendation"])
    r5_membership = read_csv(source["r5_membership"])

    table_map = {
        outputs["fund_classification_snapshot"]: build_fund_classification_snapshot(
            fund_universe, classification_df, snapshot_id, snapshot_date
        ),
        outputs["fund_eligibility_snapshot"]: build_fund_eligibility_snapshot(
            fund_universe, snapshot_id, snapshot_date
        ),
        outputs["cluster_object_snapshot"]: build_cluster_object_snapshot(
            cluster_object_df, r3_summary, r3_representative, snapshot_id, score_date
        ),
        outputs["representative_score_snapshot"]: build_representative_score_snapshot(
            r3_representative, snapshot_id, score_date
        ),
        outputs["master_fund_score_snapshot"]: build_master_fund_score_snapshot(
            r4_detail, r4_summary, snapshot_id, score_date
        ),
        outputs["share_class_recommendation_snapshot"]: build_share_class_recommendation_snapshot(
            r5_share_recommendation, snapshot_id, snapshot_date
        ),
        outputs["pool_membership_history"]: build_pool_membership_history(
            r5_membership, snapshot_id, snapshot_date
        ),
        outputs["review_task"]: build_review_task(
            r3_low_confidence, r4_low_confidence, r3_summary, snapshot_id, snapshot_date
        ),
    }

    manifest = {
        "snapshot_id": snapshot_id,
        "created_at": datetime.now().isoformat(),
        "source_files": resolved_source,
        "tables": [],
    }

    for filename, df in table_map.items():
        target = snapshot_dir / filename
        write_csv(df, target)
        manifest["tables"].append(
            {
                "table": filename.replace(".csv", ""),
                "path": str(target),
                "row_count": int(len(df)),
                "column_count": int(len(df.columns)),
            }
        )

    manifest_path = snapshot_dir / outputs["manifest"]
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

    print(f"snapshot_id={snapshot_id}")
    print(f"snapshot_dir={snapshot_dir}")
    for item in manifest["tables"]:
        print(f"{item['table']}={item['row_count']}")


if __name__ == "__main__":
    main()
