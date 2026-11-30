BEGIN;
CREATE TABLE ishares.global_portfolio_facts (series_id varchar(48) NOT NULL,date date NOT NULL,pe double precision,pb double precision,effective_duration_years double precision,update_time timestamp DEFAULT CURRENT_TIMESTAMP,PRIMARY KEY(series_id,date));
CREATE VIEW rawdata.global_portfolio_facts AS SELECT * FROM ishares.global_portfolio_facts;
COMMIT;
