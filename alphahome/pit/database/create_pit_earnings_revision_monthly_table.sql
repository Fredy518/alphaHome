CREATE TABLE IF NOT EXISTS pit.pit_earnings_revision_monthly (
    obs_date date NOT NULL,
    universe_type text NOT NULL CHECK (universe_type IN ('sw_l1','index')),
    universe_code text NOT NULL,
    start_date date NOT NULL,
    previous_member_date date,
    current_member_date date,
    target_year int NOT NULL,
    next_year_weight double precision NOT NULL CHECK (next_year_weight BETWEEN 0 AND 1),
    common_stocks int NOT NULL,
    matched_stocks int NOT NULL CHECK (matched_stocks BETWEEN 0 AND common_stocks),
    matched_pairs int NOT NULL,
    new_report_pairs int NOT NULL CHECK (new_report_pairs BETWEEN 0 AND matched_pairs),
    stock_coverage double precision NOT NULL CHECK (stock_coverage BETWEEN 0 AND 1),
    up_stocks int NOT NULL,
    down_stocks int NOT NULL,
    entries int,
    exits int,
    opening_np double precision,
    closing_np double precision,
    revision_rate double precision,
    revision_breadth double precision CHECK (revision_breadth BETWEEN -1 AND 1),
    is_revision_eligible boolean NOT NULL,
    quality_reasons jsonb NOT NULL,
    source_max_report_date date,
    availability_basis text NOT NULL,
    revision_version text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (obs_date,universe_type,universe_code),
    CHECK (previous_member_date<=start_date AND current_member_date<=obs_date AND source_max_report_date<=obs_date),
    CHECK (up_stocks+down_stocks<=matched_stocks AND start_date<obs_date),
    CHECK (NOT is_revision_eligible OR (revision_rate IS NOT NULL AND revision_breadth IS NOT NULL AND new_report_pairs>0 AND quality_reasons='[]'::jsonb))
);
COMMENT ON TABLE pit.pit_earnings_revision_monthly IS '固定期初自然日权重、两期共同成分及每股至少三家共同机构。按研报日期重建，未认证历史实际接收时间。';
COMMENT ON COLUMN pit.pit_earnings_revision_monthly.revision_rate IS '两端逐年机构中位数加权求和后相对变化，小数。使用时要求 is_revision_eligible。';
COMMENT ON COLUMN pit.pit_earnings_revision_monthly.revision_breadth IS '上调股数减下调股数，除以匹配股票数，小数。';
COMMENT ON COLUMN pit.pit_earnings_revision_monthly.opening_np IS '匹配股票期初预测利润合计，万元。跨月基数可能不同。';
COMMENT ON COLUMN pit.pit_earnings_revision_monthly.closing_np IS '匹配股票期末预测利润合计，固定期初权重，万元。';
