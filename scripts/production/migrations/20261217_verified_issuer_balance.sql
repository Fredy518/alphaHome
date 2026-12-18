-- Reviewed consolidated balances in yuan. Equity excludes non-controlling interests.
-- Keep filing provenance separate from provider responses.
CREATE TABLE IF NOT EXISTS pit.verified_issuer_balance (
    ts_code text NOT NULL, end_date date NOT NULL, ann_date date NOT NULL,
    tot_assets numeric(20,4) NOT NULL, tot_liab numeric(20,4) NOT NULL,
    tot_equity numeric(20,4) NOT NULL, document text NOT NULL,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (ts_code, end_date, ann_date), CHECK (ann_date >= end_date)
);
INSERT INTO pit.verified_issuer_balance
    (ts_code, end_date, ann_date, tot_assets, tot_liab, tot_equity, document)
VALUES
    ('000040.SZ', '2024-03-31', '2024-07-05', 23616632680.82, 12532270108.19, 11082800711.40, 'https://static.cninfo.com.cn/finalpage/2024-07-05/1220543390.PDF#page=6'),
    ('000413.SZ', '2024-03-31', '2024-07-05', 57921357069.11, 36328808390.55, 20705012190.57, 'https://static.cninfo.com.cn/finalpage/2024-07-05/1220543318.PDF#page=6'),
    ('300630.SZ', '2024-03-31', '2024-07-05', 6598868181.23, 3625590474.64, 2973277706.59, 'https://static.cninfo.com.cn/finalpage/2024-07-05/1220543574.PDF#page=9'),
    ('600190.SH', '2024-06-30', '2024-11-01', 15793983691.64, 10144550881.28, 5550090799.29, 'https://static.cninfo.com.cn/finalpage/2024-11-01/1221588529.PDF#page=46')
ON CONFLICT (ts_code, end_date, ann_date) DO NOTHING;
