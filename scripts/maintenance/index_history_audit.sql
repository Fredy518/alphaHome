-- AlphaDB 2027-01-01 historical index repair. Read-only, no external files.
-- Source identifies the repair batch, not any later provider revision.
-- Compute changes over consecutive observed closes, never assume a missing session traded.
WITH heads(code, since, until_exclusive, source) AS (
    VALUES
        ('000847.SH', DATE '2014-03-31', DATE '2015-05-14', 'tinysoft.markettable'),
        ('000853.SH', DATE '2015-06-08', DATE '2015-10-27', 'tinysoft.markettable'),
        ('399298.SZ', DATE '2008-12-31', DATE '2009-01-05', 'cnindex.history'),
        ('399299.SZ', DATE '2008-12-31', DATE '2009-01-05', 'cnindex.history'),
        ('399302.SZ', DATE '2008-12-31', DATE '2009-01-05', 'cnindex.history'),
        ('399402.SZ', DATE '2005-01-04', DATE '2013-10-28', 'cnindex.history'),
        ('399404.SZ', DATE '2005-01-04', DATE '2013-12-05', 'cnindex.history'),
        ('399670.SZ', DATE '2005-01-04', DATE '2013-10-28', 'cnindex.history'),
        ('399296.SZ', DATE '2012-12-31', DATE '2013-01-04', 'cnindex.history')
), groups(code, source, days) AS (
    VALUES
        ('000003.SH', 'tushare.index_daily', '19950109 19950126 19960209 19960212 19960819 19970711'),
        ('000004.SH', 'tushare.index_daily', '19950215 19950216 19950418 19950509 19950531 19950704 19950904 19950914'),
        ('000004.SH', 'tushare.index_daily', '19951103 19951106 19951116 19951121 19960329 19960502'),
        ('000005.SH', 'tushare.index_daily', '19950109 19950406 19950417 19950502 19950509 19950904 19950914 19950925'),
        ('000005.SH', 'tushare.index_daily', '19951020 19951103 19951116 19951121 19951127 19960212 19960329 19960819'),
        ('000005.SH', 'tushare.index_daily', '19970711'),
        ('000006.SH', 'tushare.index_daily', '19950215 19950502 19950509 19950711 19950904 19950914 19951103 19951116'),
        ('000006.SH', 'tushare.index_daily', '19951121 19960212 19960329 19960412 19960819'),
        ('000007.SH', 'tushare.index_daily', '19950127 19950216 19950306 19950502 19950509 19950628 19950904 19950914'),
        ('000007.SH', 'tushare.index_daily', '19951103 19951116 19951121 19960212 19960329 19960517 19960520 19960521'),
        ('000007.SH', 'tushare.index_daily', '19960522 19960524 19960819'),
        ('000008.SH', 'tushare.idx_factor_pro', '19941206 19941212 19950330 19950502'),
        ('000008.SH', 'tushare.index_daily', '19950811 19960819'),
        ('399002.SZ', 'tushare.index_daily', '19950123 19950124 19950125 19950126 19950213 19950214 19950215 19950216'),
        ('399002.SZ', 'tushare.index_daily', '19950217 19950220 19950221 19950223 19950224 19950301 19950302 19950303'),
        ('399002.SZ', 'tushare.index_daily', '19950307 19950308 19950315 19950316 19950317 19950320 19950321 19950322'),
        ('399002.SZ', 'tushare.index_daily', '19950323 19950324 19950328 19950329 19950330 19950331 19950404 19950406'),
        ('399002.SZ', 'tushare.index_daily', '19950407 19950410 19950412 19950413 19950414 19950417 19950418 19950419'),
        ('399002.SZ', 'tushare.index_daily', '19950420 19950421 19950502 19950504 19950505 19950508 19950509 19950510'),
        ('399002.SZ', 'tushare.index_daily', '19950512 19950519 19950523 19950524 19950525 19950526 19950529 19950530'),
        ('399002.SZ', 'tushare.index_daily', '19950531 19950606 19950607 19950608 19950612 19950614 19950626 19950630'),
        ('399002.SZ', 'tushare.index_daily', '19950815 19950818 19951101 19960308 19960521 19960531 19960924 19961219'),
        ('399002.SZ', 'tushare.index_daily', '19961220 19961223 19961227 19961231 19970103 19970110 19970113 19970115'),
        ('399002.SZ', 'tushare.index_daily', '19970117 19970120 19970121 19970124 19970128 19970131 19970226 19970303'),
        ('399002.SZ', 'tushare.index_daily', '19970307 19970311 19970314 19970318 19970321 19970324 19970404 19970415'),
        ('399002.SZ', 'tushare.index_daily', '19970417 19970422 19970424 19970425 19970506 19970508 19970512 19970515'),
        ('399002.SZ', 'tushare.index_daily', '19970520 19970612 19970617 19970624 19970707 19970709 19970722 19970728'),
        ('399002.SZ', 'tushare.index_daily', '19970806 19970813 19970814 19970818 19970819 19970901 19970902 19970904'),
        ('399002.SZ', 'tushare.index_daily', '19970905 19970908 19970911 19970915 19970918 19970919 19970923 19971006'),
        ('399002.SZ', 'tushare.index_daily', '19971007 19971010 19971014 19971114 19971117 19971119 19971120 19980112'),
        ('399002.SZ', 'tushare.index_daily', '19980406 19980409 19980413 19980424 19980506 19980511 19980727 19980814'),
        ('399002.SZ', 'tushare.index_daily', '19980818 19980827 19980925 19981009 19981016 19981130 19981218 19981222'),
        ('399002.SZ', 'tushare.index_daily', '19990427 19990810'),
        ('399003.SZ', 'tushare.index_daily', '19950123 19950124 19950125 19950126 19950213 19950214 19950216 19950217'),
        ('399003.SZ', 'tushare.index_daily', '19950220 19950221 19950222 19950223 19950224 19950301 19950303 19950306'),
        ('399003.SZ', 'tushare.index_daily', '19950307 19950308 19950309 19950313 19950314 19950315 19950317 19950320'),
        ('399003.SZ', 'tushare.index_daily', '19950321 19950322 19950323 19950324 19950327 19950328 19950329 19950330'),
        ('399003.SZ', 'tushare.index_daily', '19950331 19950403 19950404 19950405 19950406 19950407 19950410 19950411'),
        ('399003.SZ', 'tushare.index_daily', '19950413 19950418 19950419 19950420 19950421 19950424 19950425 19950426'),
        ('399003.SZ', 'tushare.index_daily', '19950427 19950428 19950502 19950504 19950505 19950531 19960521 19961219'),
        ('399003.SZ', 'tushare.index_daily', '19961220 19961223 19961224 19961231 19970103 19970110 19970113 19970117'),
        ('399003.SZ', 'tushare.index_daily', '19970120 19970121 19970124 19970128 19970131 19970221 19970303 19970307'),
        ('399003.SZ', 'tushare.index_daily', '19970314 19970318 19970324 19970325 19970415 19970418 19970422 19970424'),
        ('399003.SZ', 'tushare.index_daily', '19970506 19970508 19970515 19970520 19970526 19970624 19970707 19970708'),
        ('399003.SZ', 'tushare.index_daily', '19970709 19970722 19970725 19970728 19970813 19970815 19970819 19970820'),
        ('399003.SZ', 'tushare.index_daily', '19970821 19970901 19970902 19970905 19970908 19970911 19970915 19970918'),
        ('399003.SZ', 'tushare.index_daily', '19970919 19970922 19970930 19971007 19971008 19971009 19971014 19971111'),
        ('399003.SZ', 'tushare.index_daily', '19971114 19971117 19971118 19971119 19971120 19980105 19980409 19980424'),
        ('399003.SZ', 'tushare.index_daily', '19980506 19980511 19980515 19980608 19980925 19981016 19981030 19981222'),
        ('399003.SZ', 'tushare.index_daily', '19990118 19990427 19990810'),
        ('399106.SZ', 'tushare.index_daily', '19960119 19960308 19960510 19960521 19960531 19960924 19961219 19961223'),
        ('399106.SZ', 'tushare.index_daily', '19961224 19961227 19961231 19970103 19970110 19970113 19970115 19970117'),
        ('399106.SZ', 'tushare.index_daily', '19970124 19970128 19970131 19970226 19970307 19970314 19970318 19970325'),
        ('399106.SZ', 'tushare.index_daily', '19970331 19970417 19970418 19970421 19970422 19970425 19970506 19970508'),
        ('399106.SZ', 'tushare.index_daily', '19970512 19970515 19970520 19970526 19970612 19970624 19970708 19970725'),
        ('399106.SZ', 'tushare.index_daily', '19970804 19970805 19970806 19970807 19970814 19970815 19970818 19970819'),
        ('399106.SZ', 'tushare.index_daily', '19970820 19970901 19970902 19970903 19970911 19970917 19970918 19970922'),
        ('399106.SZ', 'tushare.index_daily', '19970929 19971007 19971008 19971009 19971010 19971016 19971028 19971111'),
        ('399106.SZ', 'tushare.index_daily', '19971114 19971117 19971119 19971120 19980406 19980424 19980506 19980608'),
        ('399106.SZ', 'tushare.index_daily', '19980814 19980818 19980819 19980827 19981009 19981013 19981014 19981130'),
        ('399106.SZ', 'tushare.index_daily', '19981218 19981222 19990118 19990810'),
        ('399107.SZ', 'tushare.index_daily', '19960119 19960308 19960510 19960521 19960531 19960924 19961219 19961223'),
        ('399107.SZ', 'tushare.index_daily', '19961224 19961227 19961231 19970103 19970113 19970115 19970117 19970124'),
        ('399107.SZ', 'tushare.index_daily', '19970128 19970226 19970307 19970314 19970318 19970324 19970325 19970331'),
        ('399107.SZ', 'tushare.index_daily', '19970404 19970417 19970418 19970421 19970422 19970425 19970506 19970508'),
        ('399107.SZ', 'tushare.index_daily', '19970512 19970515 19970520 19970526 19970612 19970624 19970708 19970725'),
        ('399107.SZ', 'tushare.index_daily', '19970804 19970805 19970806 19970807 19970814 19970815 19970818 19970819'),
        ('399107.SZ', 'tushare.index_daily', '19970820 19970901 19970902 19970903 19970911 19970917 19970918 19970922'),
        ('399107.SZ', 'tushare.index_daily', '19971007 19971008 19971009 19971010 19971016 19971028 19971111 19971114'),
        ('399107.SZ', 'tushare.index_daily', '19971117 19971119 19971120 19980406 19980424 19980506 19980608 19980727'),
        ('399107.SZ', 'tushare.index_daily', '19980814 19980818 19980827 19981009 19981013 19981014 19981130 19981218'),
        ('399107.SZ', 'tushare.index_daily', '19981222 19990118 19990810'),
        ('399108.SZ', 'tushare.index_daily', '19960521 19960612 19960710 19960722 19960923 19961003 19961101 19961219'),
        ('399108.SZ', 'tushare.index_daily', '19961223 19961224 19961231 19970103 19970110 19970113 19970115 19970120'),
        ('399108.SZ', 'tushare.index_daily', '19970121 19970124 19970128 19970131 19970221 19970226 19970303 19970307'),
        ('399108.SZ', 'tushare.index_daily', '19970311 19970314 19970318 19970321 19970325 19970404 19970415 19970417'),
        ('399108.SZ', 'tushare.index_daily', '19970421 19970422 19970424 19970425 19970508 19970512 19970515 19970520'),
        ('399108.SZ', 'tushare.index_daily', '19970526 19970612 19970617 19970624 19970709 19970725 19970728 19970805'),
        ('399108.SZ', 'tushare.index_daily', '19970806 19970807 19970813 19970815 19970819 19970820 19970821 19970901'),
        ('399108.SZ', 'tushare.index_daily', '19970902 19970903 19970905 19970908 19970911 19970915 19970916 19970918'),
        ('399108.SZ', 'tushare.index_daily', '19970919 19970922 19970929 19971006 19971007 19971009 19971014 19971016'),
        ('399108.SZ', 'tushare.index_daily', '19971028 19971111 19971114 19971117 19971119 19971120 19980409 19980424'),
        ('399108.SZ', 'tushare.index_daily', '19980506 19980511 19980814 19980819 19980925 19981009 19981013 19981016'),
        ('399108.SZ', 'tushare.index_daily', '19981030 19981222 19990118 19990615 19990810')
), resolved AS (
    SELECT code, source, unnest(string_to_array(days, ' ')::date[]) AS day
    FROM groups
), bounds AS (
    SELECT code, min(day) AS lo, max(day) AS hi
    FROM (
        SELECT code, day FROM resolved
        UNION ALL SELECT code, since FROM heads
        UNION ALL SELECT code, until_exclusive FROM heads
    ) b GROUP BY code
), samples AS (
    SELECT x.ts_code, x.trade_date, x.close, x.pre_close, x.pct_change,
           coalesce(r.source,h.source) AS repair_source,
           CASE WHEN r.code IS NOT NULL THEN 'conflict'
                WHEN h.code IS NOT NULL THEN 'history' END AS scope,
           x.trade_date < b.list_date AS retrospective,
           (x.open IS NULL OR x.high IS NULL OR x.low IS NULL) AS incomplete_candle
    FROM bounds t
    JOIN rawdata.index_factor_pro x ON x.ts_code=t.code
        AND x.trade_date BETWEEN t.lo-30 AND t.hi+30
    JOIN rawdata.index_basic b ON b.ts_code=x.ts_code
    LEFT JOIN resolved r ON r.code=x.ts_code AND r.day=x.trade_date
    LEFT JOIN heads h ON h.code=x.ts_code
        AND x.trade_date>=h.since AND x.trade_date<h.until_exclusive
), linked AS (
    SELECT s.*, lag(trade_date) OVER w AS previous_date,
           lag(close) OVER w AS previous_close, lag(scope) OVER w AS prior_scope
    FROM samples s
    WINDOW w AS (PARTITION BY ts_code ORDER BY trade_date)
)
SELECT ts_code, trade_date, coalesce(scope,'following') AS review_scope, repair_source,
       retrospective, incomplete_candle, previous_date, previous_close, close, pre_close,
       pre_close-previous_close AS reference_gap, pct_change AS stored_pct,
       round((close/nullif(previous_close,0)-1)*100, 6) AS close_to_close_pct,
       CASE WHEN previous_date IS NOT NULL THEN EXISTS (
           SELECT 1 FROM rawdata.others_calendar c
           WHERE c.exchange='SSE' AND c.is_open=1
             AND c.cal_date>previous_date AND c.cal_date<trade_date
       ) END AS intervening_session
FROM linked
WHERE scope IS NOT NULL OR prior_scope IS NOT NULL
ORDER BY ts_code COLLATE "C", trade_date;
