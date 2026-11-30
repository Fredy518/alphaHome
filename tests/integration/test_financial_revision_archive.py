import json
import logging
from types import SimpleNamespace

import asyncpg
import pandas as pd
import pytest

from alphahome.common.db_components.database_operations_mixin import DatabaseOperationsMixin
from alphahome.common.financial_source_versions import resolve_financial_source_versions
from alphahome.common.source_observations import CREATE_SQL

pytestmark = [pytest.mark.integration, pytest.mark.requires_db]


@pytest.mark.asyncio
@pytest.mark.parametrize('fail_write', [False, True])
async def test_both_provider_versions_are_atomic_with_the_selected_payload(isolated_database_url, fail_write):
    pool=await asyncpg.create_pool(isolated_database_url,min_size=1,max_size=1)

    class Harness(DatabaseOperationsMixin):
        def __init__(self):
            self.pool=pool
            self.resolver=SimpleNamespace(get_schema_and_table=lambda target:('public','revision_archive_test'))
            self.logger=logging.getLogger(__name__)

    try:
        async with pool.acquire() as c:
            assert await c.fetchval("SELECT to_regclass('tushare.financial_source_observation')") is None
            await c.execute('CREATE SCHEMA IF NOT EXISTS tushare')
            await c.execute(CREATE_SQL)
            await c.execute('CREATE TABLE public.revision_archive_test(id int PRIMARY KEY,value numeric CHECK(value>=0),update_time timestamp)')
            await c.execute('INSERT INTO public.revision_archive_test(id,value) VALUES(1,10)')
        source=pd.DataFrame({'id':[1,1],'value':[None,-1 if fail_write else 20],'update_flag':['0','1']})
        frame=resolve_financial_source_versions(source,['id'],'update_flag','update_time')
        args=dict(target=SimpleNamespace(archive_source_versions=True,schema_def={}),conflict_columns=['id'],update_columns=['value'],timestamp_column='update_time')
        if fail_write:
            with pytest.raises(asyncpg.CheckViolationError):
                await Harness().upsert(frame,**args)
        else:
            await Harness().upsert(frame,**args)
        async with pool.acquire() as c:
            rows=await c.fetch('SELECT payload::text,availability_basis FROM tushare.financial_source_observation')
            value=await c.fetchval('SELECT value FROM public.revision_archive_test WHERE id=1')
            if fail_write:
                assert not rows and value==10
            else:
                payloads=[json.loads(r['payload']) for r in rows]
                versions=[p for p in payloads if 'update_flag' in p]
                assert {p['update_flag'] for p in versions}=={'0','1'}
                assert next(p for p in versions if p['update_flag']=='0')['value'] is None
                assert all(r['availability_basis']=='system_observed_not_publication' for r in rows)
                assert value==20
    finally:
        async with pool.acquire() as c:
            await c.execute('DROP TABLE IF EXISTS public.revision_archive_test')
            await c.execute('DROP TABLE IF EXISTS tushare.financial_source_observation')
        await pool.close()
