-- Run only through bootstrap_wind_shared_history.py, together with the verified seed.
-- Replace only the provenance constraint. Keep the original non-zero guard.
ALTER TABLE wind.p0_observation
    ADD CONSTRAINT p0_source_time CHECK (
      (observed_at IS NOT NULL AND source IN ('WSS','WSD','EDB'))
      OR (source LIKE 'WindEDB_%.xlsx' AND (observed_at IS NULL OR profile IN ('credit_curve','macro_month')))
      OR (observed_at IS NULL AND profile IN ('credit_curve','macro_month') AND
          source IN ('Wind第五批补齐_20261130.xlsx','Wind后台正式补数_20261130.xlsx'))
    ),
    DROP CONSTRAINT p0_observation_check2;
-- Block old copies of the P0 job from reserving quota for shared EDB data.
ALTER TABLE wind.p0_request ADD CONSTRAINT p0_direct_only
    CHECK (profile IN ('bond_risk','global_value'));

CREATE TABLE wind.p1_definition (
    code text PRIMARY KEY, title text NOT NULL, frequency text NOT NULL,
    unit text, api text NOT NULL, field text NOT NULL
);
INSERT INTO wind.p1_definition VALUES
 ('S0031550','波罗的海干散货指数(BDI)','日',NULL,'EDB','S0031550'),
 ('S0000066','中国:中国出口集装箱运价指数:综合指数','周','1998年1月1日=1000','EDB','S0000066'),
 ('M0000561','中国:产成品存货:规模以上工业企业:同比','月','%','EDB','M0000561'),
 ('M0000557','中国:利润总额:规模以上工业企业:累计同比','月','%','EDB','M0000557'),
 ('NH0200.NHF','南华工业品指数','日','点','WSD','close');

CREATE TABLE wind.shared_archive (
    sha256 text PRIMARY KEY CHECK (length(sha256)=64),
    archive_file text NOT NULL UNIQUE, requested_end date NOT NULL,
    observed_at timestamptz, workbooks jsonb NOT NULL,
    codes text[] NOT NULL, source_rows integer NOT NULL,
    added_p0 integer NOT NULL, added_p1 integer NOT NULL, review_rows integer NOT NULL,
    imported_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE wind.p1_observation (
    code text REFERENCES wind.p1_definition, obs_date date NOT NULL,
    value double precision NOT NULL CHECK (
        value > '-Infinity'::float8 AND value < 'Infinity'::float8 AND value <> -999999 AND
        (value>0 OR code IN ('M0000557','M0000561'))
    ),
    source text NOT NULL, observed_at timestamptz,
    archive_sha256 text NOT NULL REFERENCES wind.shared_archive DEFERRABLE INITIALLY DEFERRED,
    update_time timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(code,obs_date),
    CHECK (code NOT IN ('M0000557','M0000561') OR extract(day FROM obs_date+1)=1)
);
COMMENT ON TABLE wind.p1_observation IS '共享 Wind 原始文件，首次有效值，不覆盖。日期为观察日，历史提取时间未知时 observed_at 为空。';
CREATE VIEW rawdata.p1_definition AS SELECT * FROM wind.p1_definition;
CREATE VIEW rawdata.p1_observation AS SELECT * FROM wind.p1_observation;

CREATE TABLE wind.shared_review (
    code text NOT NULL, obs_date date NOT NULL, value double precision NOT NULL,
    previous_value double precision, reason text NOT NULL,
    source text NOT NULL, archive_sha256 text NOT NULL REFERENCES wind.shared_archive DEFERRABLE INITIALLY DEFERRED,
    recorded_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(code,obs_date,archive_sha256)
);
COMMENT ON TABLE wind.shared_review IS '原始零值存疑或后续修订。供人工核验，不参与正式序列和衍生计算。';
CREATE VIEW wind.shared_coverage AS
WITH facts AS (
    SELECT code,obs_date,observed_at FROM wind.p1_observation
    UNION ALL
    SELECT code,obs_date,observed_at FROM wind.p0_observation WHERE profile IN ('credit_curve','macro_month')
), defs AS (
    SELECT code,title,frequency FROM wind.p1_definition
    UNION ALL
    SELECT code,title,CASE WHEN profile='macro_month' THEN '月' ELSE '日' END
    FROM wind.p0_definition WHERE api='EDB'
)
SELECT code,title,frequency,min(obs_date) AS first_date,max(obs_date) AS last_date,
       count(obs_date) AS n,count(observed_at) AS timed,
       (SELECT count(*) FROM wind.shared_review r WHERE r.code=d.code) AS review_rows,
       (SELECT max(requested_end) FROM wind.shared_archive s WHERE d.code=ANY(s.codes)) AS archive_end
FROM defs d LEFT JOIN facts USING(code) GROUP BY d.code,title,frequency;
CREATE VIEW wind.p0_macro_comparable AS
    SELECT * FROM wind.p0_macro_vintages WHERE obs_date>=DATE '2019-12-31';
COMMENT ON VIEW wind.p0_macro_comparable IS '从2019年12月政府债券统计口径合并后开始。不是历史首发时点证明。';
