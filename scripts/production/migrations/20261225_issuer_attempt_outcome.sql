-- Record explicit completion evidence on daily issuer valuation attempts so
-- same-day reruns can distinguish vendor-confirmed no-new-data from unfinished claims.
ALTER TABLE issuer.valuation_attempt
    ADD COLUMN IF NOT EXISTS outcome text
        CHECK (outcome IS NULL OR outcome IN ('vendor_no_new_data', 'committed')),
    ADD COLUMN IF NOT EXISTS observed_as_of date,
    ADD COLUMN IF NOT EXISTS completed_at timestamptz;
COMMENT ON COLUMN issuer.valuation_attempt.outcome IS
    '当日查询结果：NULL=仅占位未完成；vendor_no_new_data=供应商已确认上月尚无新月报；committed=已入库';
