-- After 20261224_wind_index_ftm.sql. Never replace an unrelated mapping.
DO $$
BEGIN
  IF to_regclass('tushare.index_ftm_monthly') IS NOT NULL THEN
    RAISE EXCEPTION 'Ambiguous index_ftm_monthly mapping';
  END IF;
  IF to_regclass('rawdata.index_ftm_monthly') IS NULL THEN
    CREATE VIEW rawdata.index_ftm_monthly AS SELECT * FROM wind.index_ftm_monthly;
    COMMENT ON VIEW rawdata.index_ftm_monthly IS 'Wind 指数月度前瞻估值。历史回补的 observed_at 保留实际取数时间。';
  ELSIF NOT EXISTS (
    SELECT 1 FROM information_schema.view_table_usage
    WHERE view_schema='rawdata' AND view_name='index_ftm_monthly'
      AND table_schema='wind' AND table_name='index_ftm_monthly'
  ) THEN
    RAISE EXCEPTION 'Existing rawdata mapping differs';
  END IF;
END $$;
