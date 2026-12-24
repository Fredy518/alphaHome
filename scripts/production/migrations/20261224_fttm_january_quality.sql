-- Quality-only migration for legacy snapshots. The stored v1 values stay comparable.
-- Apply in a transaction after retaining the affected keys and flags.
DO $$
DECLARE
    t regclass;
BEGIN
    FOREACH t IN ARRAY ARRAY['pit.pit_index_fttm_monthly'::regclass,
                             'pit.pit_industry_fttm_monthly'::regclass]
    LOOP
        EXECUTE format($stmt$
            UPDATE %s AS r
            SET is_revision_eligible=false,
                revision_quality_reasons=(
                    SELECT jsonb_agg(v ORDER BY v)
                    FROM jsonb_array_elements_text(
                        coalesce(r.revision_quality_reasons,'[]'::jsonb)
                        || '["year_roll_unobservable_v1"]'::jsonb
                    ) AS q(v)
                )
            WHERE revision_version='common_stock_org_decomp_v1'
                AND extract(month from obs_date)=1 AND revision_rate IS NOT NULL
                AND NOT coalesce(revision_quality_reasons,'[]'::jsonb) ? 'year_roll_unobservable_v1'
        $stmt$,t);
    END LOOP;
END $$;
REFRESH MATERIALIZED VIEW features.mv_industry_earnings_observation_monthly;
