"""Exercise COPY, observation, and UPSERT on a disposable PostgreSQL target."""
import logging
from types import SimpleNamespace

import asyncpg
import pandas as pd
import pytest

from alphahome.common.db_components.database_operations_mixin import DatabaseOperationsMixin
from alphahome.common.financial_source_versions import resolve_financial_source_versions
from alphahome.common.source_observations import CREATE_SQL


@pytest.mark.integration
@pytest.mark.requires_db
@pytest.mark.asyncio
async def test_revision_survives_late_initial_batch(isolated_database_url):
    pool = await asyncpg.create_pool(isolated_database_url, min_size=1, max_size=1)

    class Writer(DatabaseOperationsMixin):
        def __init__(self):
            self.pool = pool
            self.resolver = SimpleNamespace(get_schema_and_table=lambda _: ('public', 'guard_test'))
            self.logger = logging.getLogger(__name__)

    keys = ['ts_code', 'end_date', 'f_ann_date']
    target = SimpleNamespace(archive_source_versions=True, financial_revision_flag='update_flag',
                             schema_def={k: {'type': 'DATE'} for k in keys[1:]})

    async def save(flag, amount):
        df = pd.DataFrame([dict(ts_code='600155.SH', end_date=pd.Timestamp('2026-06-30'),
                               f_ann_date=pd.Timestamp('2026-08-31'), value=amount, update_flag=flag)])
        frame = resolve_financial_source_versions(df, keys, 'update_flag', 'update_time')
        await Writer().upsert(frame, target, keys, timestamp_column='update_time')

    created_archive = created_target = False
    try:
        async with pool.acquire() as c:
            await c.execute("CREATE SCHEMA IF NOT EXISTS tushare")
            assert await c.fetchval("SELECT to_regclass('tushare.financial_source_observation')") is None
            await c.execute(CREATE_SQL)
            created_archive = True
            await c.execute("""CREATE TABLE public.guard_test(
                ts_code text,end_date date,f_ann_date date,value numeric,update_time timestamp,
                PRIMARY KEY(ts_code,end_date,f_ann_date))""")
            created_target = True
        await save('0', 70000)
        await save('1', 70)
        await save('0', 70)
        with pytest.raises(ValueError, match='financial_initial_overwrite'):
            await save('0', 70000)
        async with pool.acquire() as c:
            assert await c.fetchval('SELECT value FROM public.guard_test') == 70
            assert await c.fetchval("""SELECT count(*) FROM tushare.financial_source_observation
                WHERE payload->>'update_flag'='1' AND payload->>'value'='70'""") == 1
    finally:
        async with pool.acquire() as c:
            if created_target:
                await c.execute('DROP TABLE public.guard_test')
            if created_archive:
                await c.execute('DROP TABLE tushare.financial_source_observation')
        await pool.close()
