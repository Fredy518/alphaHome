-- G v1.2 QA. Keep the score, source contract and legacy SELECT * unchanged.
-- Apply after the factor tables and current receipt index are installed.
CREATE OR REPLACE VIEW factors.g_factor_week_quality AS
WITH p AS (
    SELECT calc_date, status, output_count,
           count(*) FILTER (WHERE status = 'success' AND output_count > 0) OVER w AS p_weeks,
           count(*) FILTER (WHERE status = 'expected_no_data' AND output_count = 0) OVER w AS empty_weeks,
           count(*) FILTER (WHERE status = 'success' AND output_count BETWEEN 1 AND 99) OVER w AS thin_p_weeks,
           min(calc_date) FILTER (WHERE status = 'success' AND output_count > 0) OVER () AS first_p,
           max(created_at) OVER w AS last_p_write
    FROM factors.factor_run_date
    WHERE task_name = 'factor_p' AND is_current AND EXTRACT(ISODOW FROM calc_date) = 5
    WINDOW w AS (ORDER BY calc_date RANGE BETWEEN INTERVAL '730 days' PRECEDING AND CURRENT ROW)
)
SELECT g.calc_date, g.output_count AS universe_count, p.p_weeks, p.empty_weeks, p.thin_p_weeks,
       CASE
           WHEN p.status IS DISTINCT FROM 'success' OR g.output_count IS DISTINCT FROM p.output_count
             OR p.p_weeks + p.empty_weeks <> 105 OR p.last_p_write > g.created_at
             OR g.output_count <= 0 THEN 'unverified'
           WHEN g.calc_date - p.first_p < 728 THEN 'warmup'
           WHEN g.output_count < 100 THEN 'thin_cross_section'
           WHEN p.p_weeks < 105 OR p.thin_p_weeks > 0 THEN 'limited_history'
           ELSE 'standard'
       END AS history_tier
FROM factors.factor_run_date g
LEFT JOIN p ON p.calc_date = g.calc_date
WHERE g.task_name = 'factor_g' AND g.is_current AND g.status = 'success';

COMMENT ON VIEW factors.g_factor_week_quality IS
    'G 周度历史覆盖，依据当前 P/G 成功账本。730 天含当周共 105 个自然周五。小于 100 只标记小样本，不改分数。';

CREATE OR REPLACE VIEW factors.g_factor_quality AS
SELECT g.*, w.universe_count, w.p_weeks, w.empty_weeks, w.thin_p_weeks,
       coalesce(w.history_tier, 'unverified') AS history_tier,
       c.n AS valid_component_count,
       CASE c.n WHEN 4 THEN 'complete' WHEN 0 THEN 'no_components'
                ELSE 'partial' END AS component_tier
FROM factors.g_factor g
LEFT JOIN factors.g_factor_week_quality w USING (calc_date)
CROSS JOIN LATERAL (
    SELECT num_nonnulls(g.rank_es, g.rank_em, g.rank_rm, g.rank_pm) AS n
) c;

COMMENT ON VIEW factors.g_factor_quality IS
    '原始 G 及周度历史质量、个股有效分项数。无分项时原公式返回 0，不能视为有效低分。';
