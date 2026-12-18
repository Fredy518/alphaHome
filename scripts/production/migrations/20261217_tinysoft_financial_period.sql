-- Apply within a transaction before deploying the matching Tinysoft writer.
SET LOCAL lock_timeout = '5s';
DO $$
DECLARE old_key text;
BEGIN
    SELECT pg_get_constraintdef(oid) INTO old_key FROM pg_constraint
    WHERE conrelid='tinysoft.fina_pit_ext'::regclass AND contype='p';
    IF old_key = 'PRIMARY KEY (ts_code, trade_date, finance_source, metric_name, report_date)' THEN
        RETURN;
    END IF;
    IF old_key IS DISTINCT FROM 'PRIMARY KEY (ts_code, trade_date, finance_source, metric_name)' THEN
        RAISE EXCEPTION 'unexpected tinysoft financial key';
    END IF;
    ALTER TABLE tinysoft.fina_pit_ext
        ALTER COLUMN report_date SET NOT NULL,
        DROP CONSTRAINT fina_pit_ext_pkey,
        ADD PRIMARY KEY (ts_code, trade_date, finance_source, metric_name, report_date);
END $$;
