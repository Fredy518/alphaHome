CREATE SCHEMA IF NOT EXISTS fund_pool_off;

CREATE TABLE IF NOT EXISTS fund_pool_off.pipeline_run (
    run_label text PRIMARY KEY,
    root_path text NOT NULL,
    run_dir text NOT NULL,
    created_at timestamp without time zone NOT NULL,
    stage_order jsonb NOT NULL,
    skip_copy boolean NOT NULL DEFAULT false,
    pipeline_manifest jsonb NOT NULL,
    db_loaded_at timestamp without time zone NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS fund_pool_off.snapshot_batch (
    snapshot_id text PRIMARY KEY,
    run_label text NOT NULL REFERENCES fund_pool_off.pipeline_run(run_label),
    snapshot_dir text NOT NULL,
    snapshot_created_at timestamp without time zone,
    update_cycle text,
    source_files jsonb NOT NULL,
    snapshot_manifest jsonb NOT NULL,
    load_status text NOT NULL DEFAULT 'loading',
    db_loaded_at timestamp without time zone NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS fund_pool_off.snapshot_load_audit (
    snapshot_id text NOT NULL REFERENCES fund_pool_off.snapshot_batch(snapshot_id),
    table_name text NOT NULL,
    expected_row_count integer,
    loaded_row_count integer,
    load_strategy text NOT NULL,
    status text NOT NULL,
    error_message text,
    load_started_at timestamp without time zone NOT NULL DEFAULT now(),
    load_finished_at timestamp without time zone,
    PRIMARY KEY (snapshot_id, table_name)
);

CREATE TABLE IF NOT EXISTS fund_pool_off.fund_classification_snapshot (
    snapshot_id text NOT NULL REFERENCES fund_pool_off.snapshot_batch(snapshot_id),
    as_of_date date NOT NULL,
    master_fund_id text NOT NULL,
    master_fund_code text NOT NULL,
    master_fund_name text,
    manager_name text,
    fund_family text,
    fund_type text,
    invest_type text,
    hard_class_lv1 text,
    hard_class_lv2 text,
    classification_status text,
    classification_reason text,
    benchmark text,
    sample_tier text,
    research_scope text,
    history_months double precision,
    data_complete_flag smallint,
    PRIMARY KEY (snapshot_id, master_fund_code)
);

CREATE TABLE IF NOT EXISTS fund_pool_off.fund_eligibility_snapshot (
    snapshot_id text NOT NULL REFERENCES fund_pool_off.snapshot_batch(snapshot_id),
    as_of_date date NOT NULL,
    master_fund_id text,
    master_fund_code text NOT NULL,
    master_fund_name text,
    research_scope text,
    sample_tier text,
    eligibility_flag smallint,
    data_complete_flag smallint,
    subscription_status text,
    include_reason text,
    exclude_reason text,
    note text,
    PRIMARY KEY (snapshot_id, master_fund_code)
);

CREATE TABLE IF NOT EXISTS fund_pool_off.cluster_object_snapshot (
    snapshot_id text NOT NULL REFERENCES fund_pool_off.snapshot_batch(snapshot_id),
    score_date date NOT NULL,
    object_id text NOT NULL,
    object_label text,
    object_family text,
    object_subgroup text,
    risk_source_tag text,
    strategy_tag text,
    theme_tag text,
    tag_confidence text,
    tag_source text,
    tag_review_tier text,
    tag_review_priority text,
    tag_review_action text,
    tag_evidence_summary text,
    tag_review_reason text,
    object_method text,
    cluster_scope_version text,
    formal_scope_flag smallint,
    primary_method text,
    cluster_unit_key text,
    feature_ready_flag smallint,
    method_reason text,
    member_count integer,
    return_member_count_1y integer,
    return_member_count_3y integer,
    within_corr_1y double precision,
    within_corr_3y double precision,
    drift_watch_flag smallint,
    confidence_level text,
    top1_top2_gap double precision,
    representative_master_fund_id text,
    representative_master_fund_code text,
    representative_master_fund_name text,
    representative_score double precision,
    representative_type text,
    PRIMARY KEY (snapshot_id, object_id)
);

CREATE TABLE IF NOT EXISTS fund_pool_off.representative_score_snapshot (
    snapshot_id text NOT NULL REFERENCES fund_pool_off.snapshot_batch(snapshot_id),
    score_date date NOT NULL,
    object_id text NOT NULL,
    object_label text,
    object_family text,
    object_subgroup text,
    object_method text,
    master_fund_id text,
    master_fund_code text NOT NULL,
    master_fund_name text,
    manager_name text,
    representative_score double precision,
    rank_in_object integer,
    representative_type text,
    confidence_level text,
    top1_top2_gap double precision,
    member_count integer,
    corr_to_group_1y double precision,
    corr_to_group_3y double precision,
    te_to_group_1y double precision,
    te_to_group_3y double precision,
    within_corr_1y double precision,
    within_corr_3y double precision,
    drift_watch_flag smallint,
    PRIMARY KEY (snapshot_id, object_id, master_fund_code)
);

CREATE TABLE IF NOT EXISTS fund_pool_off.master_fund_score_snapshot (
    snapshot_id text NOT NULL REFERENCES fund_pool_off.snapshot_batch(snapshot_id),
    score_date date NOT NULL,
    object_id text NOT NULL,
    object_label text,
    object_family text,
    object_subgroup text,
    risk_source_tag text,
    strategy_tag text,
    theme_tag text,
    tag_confidence text,
    tag_source text,
    tag_review_tier text,
    tag_review_priority text,
    tag_review_action text,
    tag_evidence_summary text,
    tag_review_reason text,
    score_template_variant text,
    selection_template_reason text,
    master_fund_id text,
    master_fund_code text NOT NULL,
    master_fund_name text,
    manager_name text,
    master_fund_score double precision,
    rank_in_group integer,
    keep_flag smallint,
    keep_rule text,
    group_confidence text,
    performance_score double precision,
    performance_short_score double precision,
    drawdown_score double precision,
    manager_score double precision,
    fee_score double precision,
    aum_score double precision,
    history_score double precision,
    benchmark_relative_score double precision,
    peer_relative_score double precision,
    relative_performance_score double precision,
    style_stability_score double precision,
    migration_path_score double precision,
    family_tiebreak_score double precision,
    PRIMARY KEY (snapshot_id, object_id, master_fund_code)
);

CREATE TABLE IF NOT EXISTS fund_pool_off.share_class_recommendation_snapshot (
    snapshot_id text NOT NULL REFERENCES fund_pool_off.snapshot_batch(snapshot_id),
    snapshot_date date NOT NULL,
    holding_scenario text NOT NULL,
    recommended_share_code text NOT NULL,
    recommended_share_name text,
    recommended_share_type text,
    backup_share_code text,
    backup_share_name text,
    backup_share_type text,
    share_selection_confidence text,
    share_selection_rule text,
    estimated_holding_cost_bps double precision,
    cost_model_status text,
    cost_model_reason text,
    annual_fee_bps double precision,
    purchase_fee_bps double precision,
    redemption_fee_bps double precision,
    fee_snapshot_date date,
    cost_model_source text,
    master_fund_id text,
    master_fund_code text,
    master_fund_name text,
    object_id text,
    object_label text,
    object_family text,
    object_subgroup text,
    keep_rule text,
    rank_in_group integer,
    PRIMARY KEY (snapshot_id, object_id, holding_scenario, recommended_share_code, keep_rule)
);

ALTER TABLE IF EXISTS fund_pool_off.share_class_recommendation_snapshot
    DROP CONSTRAINT IF EXISTS share_class_recommendation_snapshot_pkey;

ALTER TABLE IF EXISTS fund_pool_off.share_class_recommendation_snapshot
    ADD CONSTRAINT share_class_recommendation_snapshot_pkey
    PRIMARY KEY (snapshot_id, object_id, holding_scenario, recommended_share_code, keep_rule);

CREATE TABLE IF NOT EXISTS fund_pool_off.pool_membership_history (
    snapshot_id text NOT NULL REFERENCES fund_pool_off.snapshot_batch(snapshot_id),
    snapshot_date date NOT NULL,
    pool_name text NOT NULL,
    member_status text,
    object_id text,
    object_label text,
    object_family text,
    object_subgroup text,
    risk_source_tag text,
    strategy_tag text,
    theme_tag text,
    master_fund_code text,
    master_fund_name text,
    recommended_share_code text NOT NULL,
    recommended_share_name text,
    holding_scenario text,
    backup_share_code text,
    backup_share_name text,
    keep_rule text,
    rank_in_group integer,
    selection_reason text,
    PRIMARY KEY (snapshot_id, pool_name, recommended_share_code)
);

ALTER TABLE IF EXISTS fund_pool_off.pool_membership_history
    ALTER COLUMN object_id DROP NOT NULL;

ALTER TABLE IF EXISTS fund_pool_off.cluster_object_snapshot
    ADD COLUMN IF NOT EXISTS risk_source_tag text,
    ADD COLUMN IF NOT EXISTS strategy_tag text,
    ADD COLUMN IF NOT EXISTS theme_tag text,
    ADD COLUMN IF NOT EXISTS tag_confidence text,
    ADD COLUMN IF NOT EXISTS tag_source text,
    ADD COLUMN IF NOT EXISTS tag_review_tier text,
    ADD COLUMN IF NOT EXISTS tag_review_priority text,
    ADD COLUMN IF NOT EXISTS tag_review_action text,
    ADD COLUMN IF NOT EXISTS tag_evidence_summary text,
    ADD COLUMN IF NOT EXISTS tag_review_reason text;

ALTER TABLE IF EXISTS fund_pool_off.master_fund_score_snapshot
    ADD COLUMN IF NOT EXISTS risk_source_tag text,
    ADD COLUMN IF NOT EXISTS strategy_tag text,
    ADD COLUMN IF NOT EXISTS theme_tag text,
    ADD COLUMN IF NOT EXISTS tag_confidence text,
    ADD COLUMN IF NOT EXISTS tag_source text,
    ADD COLUMN IF NOT EXISTS tag_review_tier text,
    ADD COLUMN IF NOT EXISTS tag_review_priority text,
    ADD COLUMN IF NOT EXISTS tag_review_action text,
    ADD COLUMN IF NOT EXISTS tag_evidence_summary text,
    ADD COLUMN IF NOT EXISTS tag_review_reason text,
    ADD COLUMN IF NOT EXISTS score_template_variant text,
    ADD COLUMN IF NOT EXISTS selection_template_reason text;

ALTER TABLE IF EXISTS fund_pool_off.share_class_recommendation_snapshot
    ADD COLUMN IF NOT EXISTS estimated_holding_cost_bps double precision,
    ADD COLUMN IF NOT EXISTS cost_model_status text,
    ADD COLUMN IF NOT EXISTS cost_model_reason text,
    ADD COLUMN IF NOT EXISTS annual_fee_bps double precision,
    ADD COLUMN IF NOT EXISTS purchase_fee_bps double precision,
    ADD COLUMN IF NOT EXISTS redemption_fee_bps double precision,
    ADD COLUMN IF NOT EXISTS fee_snapshot_date date,
    ADD COLUMN IF NOT EXISTS cost_model_source text;

ALTER TABLE IF EXISTS fund_pool_off.pool_membership_history
    ADD COLUMN IF NOT EXISTS risk_source_tag text,
    ADD COLUMN IF NOT EXISTS strategy_tag text,
    ADD COLUMN IF NOT EXISTS theme_tag text;

CREATE TABLE IF NOT EXISTS fund_pool_off.review_task (
    snapshot_id text NOT NULL REFERENCES fund_pool_off.snapshot_batch(snapshot_id),
    task_id text NOT NULL,
    snapshot_date date NOT NULL,
    task_type text,
    task_status text,
    priority text,
    source_stage text,
    object_id text,
    object_label text,
    object_family text,
    object_subgroup text,
    master_fund_code text,
    master_fund_name text,
    confidence_level text,
    review_reason text,
    PRIMARY KEY (snapshot_id, task_id)
);

CREATE TABLE IF NOT EXISTS fund_pool_off.review_task_resolution (
    snapshot_id text NOT NULL REFERENCES fund_pool_off.snapshot_batch(snapshot_id),
    task_id text NOT NULL,
    decision_status text NOT NULL,
    decision_action text,
    decision_owner text,
    decision_note text,
    effective_snapshot_id text,
    decision_payload jsonb NOT NULL DEFAULT '{}'::jsonb,
    decided_at timestamp without time zone NOT NULL DEFAULT now(),
    updated_at timestamp without time zone NOT NULL DEFAULT now(),
    PRIMARY KEY (snapshot_id, task_id)
);

CREATE TABLE IF NOT EXISTS fund_pool_off.review_task_resolution_audit (
    audit_id bigserial PRIMARY KEY,
    snapshot_id text NOT NULL REFERENCES fund_pool_off.snapshot_batch(snapshot_id),
    task_id text NOT NULL,
    decision_status text NOT NULL,
    decision_action text,
    decision_owner text,
    decision_note text,
    effective_snapshot_id text,
    decision_payload jsonb NOT NULL DEFAULT '{}'::jsonb,
    decided_at timestamp without time zone NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS fund_pool_off.monitor_alert_event (
    snapshot_id text NOT NULL REFERENCES fund_pool_off.snapshot_batch(snapshot_id),
    alert_code text NOT NULL,
    alert_object text NOT NULL DEFAULT '__all__',
    alert_severity text NOT NULL,
    alert_status text NOT NULL DEFAULT 'open',
    metric_name text,
    current_value double precision,
    previous_value double precision,
    delta_value double precision,
    threshold_value double precision,
    alert_message text,
    created_at timestamp without time zone NOT NULL DEFAULT now(),
    PRIMARY KEY (snapshot_id, alert_code, alert_object)
);

CREATE INDEX IF NOT EXISTS idx_off_classification_family
    ON fund_pool_off.fund_classification_snapshot (as_of_date, hard_class_lv1, hard_class_lv2);

CREATE INDEX IF NOT EXISTS idx_off_eligibility_scope
    ON fund_pool_off.fund_eligibility_snapshot (research_scope, sample_tier, eligibility_flag);

CREATE INDEX IF NOT EXISTS idx_off_cluster_object_family
    ON fund_pool_off.cluster_object_snapshot (object_family, object_subgroup, confidence_level);

CREATE INDEX IF NOT EXISTS idx_off_cluster_object_tags
    ON fund_pool_off.cluster_object_snapshot (risk_source_tag, strategy_tag, theme_tag);

CREATE INDEX IF NOT EXISTS idx_off_rep_score_object
    ON fund_pool_off.representative_score_snapshot (object_id, rank_in_object);

CREATE INDEX IF NOT EXISTS idx_off_master_score_object
    ON fund_pool_off.master_fund_score_snapshot (object_id, rank_in_group);

CREATE INDEX IF NOT EXISTS idx_off_master_score_template
    ON fund_pool_off.master_fund_score_snapshot (score_template_variant, risk_source_tag);

CREATE INDEX IF NOT EXISTS idx_off_share_reco_master
    ON fund_pool_off.share_class_recommendation_snapshot (master_fund_code, holding_scenario);

CREATE INDEX IF NOT EXISTS idx_off_pool_membership_pool
    ON fund_pool_off.pool_membership_history (pool_name, member_status, snapshot_date);

CREATE INDEX IF NOT EXISTS idx_off_review_task_status
    ON fund_pool_off.review_task (task_status, priority, snapshot_date);

CREATE INDEX IF NOT EXISTS idx_off_review_resolution_status
    ON fund_pool_off.review_task_resolution (decision_status, decided_at);

CREATE INDEX IF NOT EXISTS idx_off_review_resolution_audit_task
    ON fund_pool_off.review_task_resolution_audit (snapshot_id, task_id, decided_at);

CREATE INDEX IF NOT EXISTS idx_off_monitor_alert_status
    ON fund_pool_off.monitor_alert_event (alert_status, alert_severity, snapshot_id);

CREATE OR REPLACE VIEW fund_pool_off.latest_snapshot_batch AS
SELECT snapshot_id,
       run_label,
       snapshot_dir,
       snapshot_created_at,
       update_cycle,
       load_status,
       db_loaded_at
FROM fund_pool_off.snapshot_batch
WHERE load_status = 'loaded'
ORDER BY snapshot_created_at DESC NULLS LAST, db_loaded_at DESC, snapshot_id DESC
LIMIT 1;

CREATE OR REPLACE VIEW fund_pool_off.pool_membership_current AS
SELECT p.*
FROM fund_pool_off.pool_membership_history p
JOIN fund_pool_off.latest_snapshot_batch b
  ON p.snapshot_id = b.snapshot_id;

CREATE OR REPLACE VIEW fund_pool_off.master_fund_score_current AS
SELECT p.*
FROM fund_pool_off.master_fund_score_snapshot p
JOIN fund_pool_off.latest_snapshot_batch b
  ON p.snapshot_id = b.snapshot_id;

CREATE OR REPLACE VIEW fund_pool_off.share_class_recommendation_current AS
SELECT s.*
FROM fund_pool_off.share_class_recommendation_snapshot s
JOIN fund_pool_off.latest_snapshot_batch b
  ON s.snapshot_id = b.snapshot_id;

CREATE OR REPLACE VIEW fund_pool_off.review_task_current AS
SELECT r.*
FROM fund_pool_off.review_task r
JOIN fund_pool_off.latest_snapshot_batch b
  ON r.snapshot_id = b.snapshot_id;

CREATE OR REPLACE VIEW fund_pool_off.review_task_with_resolution_current AS
SELECT r.*,
       coalesce(d.decision_status, 'pending') as decision_status,
       d.decision_action,
       d.decision_owner,
       d.decision_note,
       d.effective_snapshot_id,
       d.decided_at,
       d.updated_at
FROM fund_pool_off.review_task_current r
LEFT JOIN fund_pool_off.review_task_resolution d
  ON r.snapshot_id = d.snapshot_id
 AND r.task_id = d.task_id;

CREATE OR REPLACE VIEW fund_pool_off.monitor_alert_current AS
SELECT a.*
FROM fund_pool_off.monitor_alert_event a
JOIN fund_pool_off.latest_snapshot_batch b
  ON a.snapshot_id = b.snapshot_id;
