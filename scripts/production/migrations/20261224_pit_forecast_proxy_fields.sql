-- Executed before writing quarterized forecast events. Rebuild old proxies from
-- public report versions, never infer single-quarter status from proxy presence.
ALTER TABLE pit.pit_income_quarterly
    ADD COLUMN IF NOT EXISTS forecast_proxy_fields varchar(32);
COMMENT ON COLUMN pit.pit_income_quarterly.forecast_proxy_fields IS
    'Forecast fields estimated from single-quarter n_income_attr_p (comma-separated)';
