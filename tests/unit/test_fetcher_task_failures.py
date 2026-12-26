import pandas as pd
import pytest
from datetime import date, datetime

from alphahome.common.constants import UpdateTypes
import alphahome.fetchers.base.fetcher_task as fetcher_task_module
from alphahome.fetchers.base.fetcher_task import FetcherTask


class _FailingBatchFetcherTask(FetcherTask):
    name = "failing_batch_fetcher"
    table_name = "failing_batch_fetcher"
    date_column = "trade_date"
    default_start_date = "20100101"

    async def get_batch_list(self, **kwargs):
        return []

    async def prepare_params(self, batch):
        return {"batch": batch}

    async def fetch_batch(self, params, stop_event=None):
        if params["batch"] == "bad":
            raise RuntimeError("batch boom")
        return pd.DataFrame({"batch": [params["batch"]]})


class _StreamingDB:
    def __init__(self, events=None):
        self.saved_chunks = []
        self.events = events

    async def get_latest_date(self, task, date_column):
        return None

    async def table_exists(self, target):
        return True

    async def ensure_table_schema_compatible(self, target):
        return None

    async def check_table_exists(self, schema, table):
        return False

    async def create_rawdata_view(self, *args, **kwargs):
        return None

    async def upsert(self, df, target, conflict_columns, update_columns, timestamp_column=None):
        self.saved_chunks.append(df.copy())
        if self.events is not None:
            self.events.append(("save", len(df)))
        return len(df)


class _StreamingBatchFetcherTask(_FailingBatchFetcherTask):
    name = "streaming_batch_fetcher"
    table_name = "streaming_batch_fetcher"
    primary_keys = ["batch"]
    schema_def = {
        "batch": {"type": "INTEGER", "constraints": "NOT NULL"},
        "value": {"type": "INTEGER"},
    }

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.process_call_lengths = []

    async def get_batch_list(self, **kwargs):
        return [1, 2, 3]

    async def fetch_batch(self, params, stop_event=None):
        batch = params["batch"]
        return pd.DataFrame({"batch": [batch], "value": [batch * 10]})

    def process_data(self, data, **kwargs):
        self.process_call_lengths.append(len(data))
        return super().process_data(data, **kwargs)


class _DefaultStreamingBatchFetcherTask(_StreamingBatchFetcherTask):
    default_stream_batches = True


class _TextPrimaryKeyTask(_FailingBatchFetcherTask):
    name = "text_primary_key_fetcher"
    table_name = "text_primary_key_fetcher"
    primary_keys = ["key"]
    schema_def = {
        "key": {"type": "TEXT", "constraints": "NOT NULL"},
        "value": {"type": "INTEGER"},
    }


@pytest.mark.asyncio
async def test_execute_batches_raises_when_any_batch_exhausts_retries():
    task = _FailingBatchFetcherTask(
        db_connection=object(),
        task_config={"concurrent_limit": 2, "max_retries": 2, "retry_delay": 0},
    )

    with pytest.raises(RuntimeError, match="1/2 batches failed"):
        await task._execute_batches(["ok", "bad"])


@pytest.mark.asyncio
async def test_streaming_execute_processes_each_batch_and_buffers_saves():
    db = _StreamingDB()
    task = _StreamingBatchFetcherTask(
        db_connection=db,
        update_type=UpdateTypes.FULL,
        task_config={"stream_batches": True, "concurrent_limit": 1, "stream_save_batch_size": 2},
    )

    result = await task.execute()

    assert result["status"] == "success"
    assert result["stream_batches"] is True
    assert result["rows"] == 3
    assert result["saved_batches"] == 2
    assert task.process_call_lengths == [1, 1, 1]
    assert [len(chunk) for chunk in db.saved_chunks] == [2, 1]


@pytest.mark.asyncio
async def test_streaming_progress_advances_after_flush(monkeypatch):
    events = []

    class _ProgressBar:
        def __init__(self, *args, **kwargs):
            events.append(("open", kwargs.get("total")))

        def update(self, value):
            events.append(("progress", value))

        def set_postfix(self, *args, **kwargs):
            return None

        def close(self):
            events.append(("close", None))

    monkeypatch.setattr(fetcher_task_module, "tqdm", _ProgressBar)
    db = _StreamingDB(events=events)
    task = _StreamingBatchFetcherTask(
        db_connection=db,
        update_type=UpdateTypes.FULL,
        task_config={"stream_batches": True, "concurrent_limit": 1, "stream_save_batch_size": 1},
    )

    result = await task.execute()

    assert result["status"] == "success"
    save_positions = [idx for idx, event in enumerate(events) if event[0] == "save"]
    progress_positions = [idx for idx, event in enumerate(events) if event[0] == "progress"]
    assert len(save_positions) == 3
    assert len(progress_positions) == 3
    assert all(save_idx < progress_idx for save_idx, progress_idx in zip(save_positions, progress_positions))


@pytest.mark.asyncio
async def test_streaming_defaults_to_full_update_type_only():
    db = _StreamingDB()
    task = _DefaultStreamingBatchFetcherTask(
        db_connection=db,
        update_type=UpdateTypes.SMART,
        task_config={"concurrent_limit": 1},
    )

    result = await task.execute()

    assert result["status"] == "success"
    assert "stream_batches" not in result
    assert result["rows"] == 3
    assert task.process_call_lengths == [3]
    assert [len(chunk) for chunk in db.saved_chunks] == [3]


@pytest.mark.asyncio
async def test_save_normalizes_text_primary_keys_before_deduplication():
    db = _StreamingDB()
    task = _TextPrimaryKeyTask(db_connection=db)
    data = pd.DataFrame(
        {
            "key": ["易拉盖高速生产设备及系统改造", "易拉盖高速生产设\r备及系统改造"],
            "value": [1, 2],
        }
    )

    result = await task._save_data(data)

    assert result["rows"] == 1
    assert len(db.saved_chunks) == 1
    assert db.saved_chunks[0].to_dict("records") == [
        {"key": "易拉盖高速生产设备及系统改造", "value": 2}
    ]


@pytest.mark.asyncio
async def test_runtime_stream_batches_override_respects_update_type_gate():
    db = _StreamingDB()
    task = _DefaultStreamingBatchFetcherTask(
        db_connection=db,
        update_type=UpdateTypes.SMART,
        task_config={"concurrent_limit": 1, "stream_save_batch_size": 2},
    )

    result = await task.execute(stream_batches=True)

    assert result["status"] == "success"
    assert "stream_batches" not in result
    assert task.process_call_lengths == [3]
    assert [len(chunk) for chunk in db.saved_chunks] == [3]


@pytest.mark.asyncio
async def test_runtime_stream_update_types_can_explicitly_stream_smart():
    db = _StreamingDB()
    task = _DefaultStreamingBatchFetcherTask(
        db_connection=db,
        update_type=UpdateTypes.SMART,
        task_config={"concurrent_limit": 1, "stream_save_batch_size": 2},
    )

    result = await task.execute(stream_batches=True, stream_update_types="smart")

    assert result["status"] == "success"
    assert result["stream_batches"] is True
    assert task.process_call_lengths == [1, 1, 1]
    assert [len(chunk) for chunk in db.saved_chunks] == [2, 1]


class _LatestDateDB:
    def __init__(self, latest_date):
        self.latest_date = latest_date

    async def get_latest_date(self, task, date_column):
        return self.latest_date


class _RecentUpdateDB:
    def __init__(self, latest_update_time, latest_date=None):
        self.latest_update_time = latest_update_time
        self.latest_date = latest_date
        self.latest_date_calls = 0

    async def table_exists(self, target):
        return True

    async def get_latest_update_time(self, target):
        return self.latest_update_time

    async def get_latest_date(self, task, date_column):
        self.latest_date_calls += 1
        return self.latest_date


class _FrozenDateTime:
    @classmethod
    def now(cls):
        return datetime(2026, 5, 20)

    @classmethod
    def strptime(cls, value, fmt):
        return datetime.strptime(value, fmt)


@pytest.mark.asyncio
async def test_smart_date_range_uses_today_anchor_when_latest_date_is_future(monkeypatch):
    monkeypatch.setattr(fetcher_task_module, "datetime", _FrozenDateTime)
    task = _FailingBatchFetcherTask(
        db_connection=_LatestDateDB(date(2026, 12, 31)),
        update_type=UpdateTypes.SMART,
        task_config={"smart_lookback_days": 30},
    )

    date_range = await task._determine_date_range()

    assert date_range == {"start_date": "20260421", "end_date": "20260520"}


@pytest.mark.asyncio
async def test_smart_initial_window_can_avoid_implicit_full_backfill(monkeypatch):
    monkeypatch.setattr(fetcher_task_module, "datetime", _FrozenDateTime)
    task = _FailingBatchFetcherTask(
        db_connection=_LatestDateDB(None),
        update_type=UpdateTypes.SMART,
        task_config={"smart_initial_lookback_days": 3},
    )

    date_range = await task._determine_date_range()

    assert date_range == {"start_date": "20260518", "end_date": "20260520"}


@pytest.mark.asyncio
async def test_smart_refresh_interval_skips_recently_updated_table(monkeypatch):
    monkeypatch.setattr(fetcher_task_module, "datetime", _FrozenDateTime)
    db = _RecentUpdateDB(datetime(2026, 5, 19, 12, 0), latest_date=date(2026, 5, 10))
    task = _FailingBatchFetcherTask(
        db_connection=db,
        update_type=UpdateTypes.SMART,
        task_config={"smart_refresh_interval_days": 7},
    )

    date_range = await task._determine_date_range()

    assert date_range is None
    assert db.latest_date_calls == 0


@pytest.mark.asyncio
async def test_smart_refresh_interval_returns_justified_expected_no_data(monkeypatch):
    monkeypatch.setattr(fetcher_task_module, "datetime", _FrozenDateTime)
    db = _RecentUpdateDB(datetime(2026, 5, 19, 12, 0), latest_date=date(2026, 5, 10))
    task = _FailingBatchFetcherTask(
        db_connection=db,
        update_type=UpdateTypes.SMART,
        task_config={"smart_refresh_interval_days": 7},
    )

    result = await task.execute()

    assert result["status"] == "expected_no_data"
    assert "最近更新时间" in result["reason"]
    assert result["rows"] == 0
    assert db.latest_date_calls == 0


@pytest.mark.asyncio
async def test_smart_refresh_interval_allows_expired_table(monkeypatch):
    monkeypatch.setattr(fetcher_task_module, "datetime", _FrozenDateTime)
    db = _RecentUpdateDB(datetime(2026, 5, 1, 12, 0), latest_date=date(2026, 5, 10))
    task = _FailingBatchFetcherTask(
        db_connection=db,
        update_type=UpdateTypes.SMART,
        task_config={"smart_lookback_days": 3, "smart_refresh_interval_days": 7},
    )

    date_range = await task._determine_date_range()

    assert date_range == {"start_date": "20260508", "end_date": "20260520"}
    assert db.latest_date_calls == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("persistent, permanent_gap", [(False, False), (True, False), (False, True)])
async def test_production_collection_resumes_only_failed_unsaved_stream_batches(
    monkeypatch, persistent, permanent_gap
):
    from collections import Counter
    from unittest.mock import AsyncMock

    from scripts.production.data_updaters.tushare import data_collection_smart_update_production as production

    fetches = Counter()

    class RecoveringFetcher(_StreamingBatchFetcherTask):
        def supports_incremental_update(self):
            return True

        async def fetch_batch(self, params, stop_event=None):
            batch = params["batch"]
            fetches[batch] += 1
            if batch == 2 and (persistent or fetches[batch] == 1):
                raise TimeoutError("temporary")
            if permanent_gap and batch == 3:
                raise ValueError("invalid data")
            return await super().fetch_batch(params, stop_event)

    db = _StreamingDB()
    task = RecoveringFetcher(
        db_connection=db, update_type=UpdateTypes.SMART,
        task_config={"stream_batches": True, "stream_update_types": ["smart"],
                     "concurrent_limit": 1, "stream_save_batch_size": 1, "max_retries": 1,
                     "continue_on_stream_batch_failure": True},
    )
    factory = AsyncMock(return_value=task)
    monkeypatch.setattr(production.UnifiedTaskFactory, "create_task_instance", factory)
    updater = production.DataCollectionProductionUpdater(
        max_workers=1, max_retries=2, retry_delay=0, receipt_dir=None,
    )
    try:
        result = await updater.execute_task_with_retry(task.name)
    finally:
        updater.executor.shutdown()
    expected = [1, 2] if permanent_gap else [1, 3] if persistent else [1, 2, 3]
    assert sorted(chunk["batch"].item() for chunk in db.saved_chunks) == expected
    assert factory.await_count == 1
    assert fetches == {1: 1, 2: 3 if persistent else 2, 3: 1}
    assert result["result"]["rows"] == len(expected)
    assert result["result"]["failed_batches"] == int(persistent or permanent_gap)
    assert result["status"] == ("partial_success" if persistent or permanent_gap else "success")


@pytest.mark.asyncio
async def test_fetch_error_is_classified_but_ambiguous_save_error_is_not(monkeypatch):
    from unittest.mock import AsyncMock

    task = _StreamingBatchFetcherTask(
        db_connection=_StreamingDB(), update_type=UpdateTypes.FULL,
        task_config={"stream_batches": False},
    )
    good_data = pd.DataFrame({"batch": [1], "value": [10]})
    monkeypatch.setattr(task, "_fetch_data", AsyncMock(side_effect=[TimeoutError(), good_data]))
    monkeypatch.setattr(task, "_save_data", AsyncMock(side_effect=TimeoutError()))
    first = await task.execute()
    second = await task.execute()
    assert first["status"] == second["status"] == "error"
    assert first["retryable"] is True
    assert second["retryable"] is False


@pytest.mark.asyncio
async def test_streaming_batch1_transient_failure_retries_within_budget(monkeypatch):
    from unittest.mock import AsyncMock
    from scripts.production.data_updaters.tushare import (
        data_collection_smart_update_production as production,
    )

    calls = {"count": 0}

    class Batch1TransientFetcher(_StreamingBatchFetcherTask):
        def supports_incremental_update(self):
            return True

        async def fetch_batch(self, params, stop_event=None):
            calls["count"] += 1
            if calls["count"] == 1:
                raise TimeoutError("batch 1 down")
            return await super().fetch_batch(params, stop_event)

    db = _StreamingDB()
    task = Batch1TransientFetcher(
        db_connection=db,
        update_type=UpdateTypes.SMART,
        task_config={
            "stream_batches": True,
            "stream_update_types": ["smart"],
            "concurrent_limit": 1,
            "stream_save_batch_size": 1,
            "max_retries": 1,
            "continue_on_stream_batch_failure": False,
        },
    )
    factory = AsyncMock(return_value=task)
    monkeypatch.setattr(production.UnifiedTaskFactory, "create_task_instance", factory)
    runner = production.DataCollectionProductionUpdater(
        max_workers=1, max_retries=2, retry_delay=0, receipt_dir=None,
    )
    try:
        outcome = await runner.execute_task_with_retry(task.name)
    finally:
        runner.executor.shutdown(wait=True)

    assert outcome["status"] == "success"
    assert outcome["attempts"] == 2
    assert outcome["result"]["rows"] == 3
    assert factory.await_count == 2


@pytest.mark.asyncio
async def test_streaming_non_continue_after_commit_resumes_remaining_and_protects_batch1(monkeypatch):
    from collections import Counter
    from unittest.mock import AsyncMock
    from scripts.production.data_updaters.tushare import (
        data_collection_smart_update_production as production,
    )

    fetches = Counter()
    commits = Counter()

    class CountingDB(_StreamingDB):
        async def upsert(self, df, target, conflict_columns, update_columns, timestamp_column=None):
            commits[df["batch"].item()] += 1
            return await super().upsert(df, target, conflict_columns, update_columns, timestamp_column)

    class Batch2TransientOnceFetcher(_StreamingBatchFetcherTask):
        def supports_incremental_update(self):
            return True

        async def fetch_batch(self, params, stop_event=None):
            batch = params["batch"]
            fetches[batch] += 1
            if batch == 2 and fetches[batch] == 1:
                raise TimeoutError("batch 2 down once")
            return await super().fetch_batch(params, stop_event)

    db = CountingDB()
    task = Batch2TransientOnceFetcher(
        db_connection=db,
        update_type=UpdateTypes.SMART,
        task_config={
            "stream_batches": True,
            "stream_update_types": ["smart"],
            "concurrent_limit": 1,
            "stream_save_batch_size": 1,
            "max_retries": 1,
            "continue_on_stream_batch_failure": False,
        },
    )
    factory = AsyncMock(return_value=task)
    monkeypatch.setattr(production.UnifiedTaskFactory, "create_task_instance", factory)
    runner = production.DataCollectionProductionUpdater(
        max_workers=1, max_retries=2, retry_delay=0, receipt_dir=None,
    )
    try:
        outcome = await runner.execute_task_with_retry(task.name)
    finally:
        runner.executor.shutdown(wait=True)

    assert outcome["status"] == "success"
    assert outcome["attempts"] == 2
    assert factory.await_count == 1
    assert fetches == {1: 1, 2: 2, 3: 1}
    assert commits == {1: 1, 2: 1, 3: 1}
    assert outcome["result"]["rows"] == 3
    assert outcome["result"]["saved_batches"] == 3
    assert outcome["result"]["failed_batches"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("persistent,permanent", [(True, False), (False, True)])
async def test_streaming_non_continue_exhausted_or_permanent_preserves_batch1(
    monkeypatch, persistent, permanent
):
    from collections import Counter
    from unittest.mock import AsyncMock
    from scripts.production.data_updaters.tushare import (
        data_collection_smart_update_production as production,
    )

    fetches = Counter()

    class Batch2FailFetcher(_StreamingBatchFetcherTask):
        def supports_incremental_update(self):
            return True

        async def fetch_batch(self, params, stop_event=None):
            batch = params["batch"]
            fetches[batch] += 1
            if batch == 2:
                raise (ValueError("bad payload") if permanent else TimeoutError("always down"))
            return await super().fetch_batch(params, stop_event)

    db = _StreamingDB()
    task = Batch2FailFetcher(
        db_connection=db,
        update_type=UpdateTypes.SMART,
        task_config={
            "stream_batches": True,
            "stream_update_types": ["smart"],
            "concurrent_limit": 1,
            "stream_save_batch_size": 1,
            "max_retries": 1,
            "continue_on_stream_batch_failure": False,
        },
    )
    factory = AsyncMock(return_value=task)
    monkeypatch.setattr(production.UnifiedTaskFactory, "create_task_instance", factory)
    runner = production.DataCollectionProductionUpdater(
        max_workers=1, max_retries=2, retry_delay=0, receipt_dir=None,
    )
    try:
        outcome = await runner.execute_task_with_retry(task.name)
    finally:
        runner.executor.shutdown(wait=True)

    assert fetches[1] == 1
    assert fetches[3] == 0
    assert outcome["result"]["rows"] == 1
    assert outcome["result"]["saved_batches"] == 1
    assert outcome["result"]["failed_batches"] == 2
    if permanent:
        assert outcome["attempts"] == 1
        assert outcome["result"]["retryable"] is False
    else:
        assert outcome["attempts"] == 3
        assert outcome["status"] == "partial_success"


@pytest.mark.asyncio
@pytest.mark.parametrize("verdict", ["committed", "not_committed", "ambiguous"])
async def test_streaming_ambiguous_save_checks_commit_state_before_replay(
    monkeypatch, verdict
):
    from collections import Counter
    from unittest.mock import AsyncMock
    from scripts.production.data_updaters.tushare import (
        data_collection_smart_update_production as production,
    )

    fetches = Counter()
    saves = Counter()
    verifies = Counter()

    class AmbiguousSaveDB(_StreamingDB):
        async def upsert(self, df, target, conflict_columns, update_columns, timestamp_column=None):
            batch_num = df["batch"].item()
            saves[batch_num] += 1
            if batch_num == 2 and saves[batch_num] == 1:
                raise TimeoutError("ack lost on batch 2")
            return await super().upsert(df, target, conflict_columns, update_columns, timestamp_column)

        async def verify_saved_rows(self, data, table_name, primary_keys):
            verifies[data["batch"].item()] += 1
            return verdict

    class ThreeBatchFetcher(_StreamingBatchFetcherTask):
        def supports_incremental_update(self):
            return True

        async def fetch_batch(self, params, stop_event=None):
            fetches[params["batch"]] += 1
            return await super().fetch_batch(params, stop_event)

    db = AmbiguousSaveDB()
    task = ThreeBatchFetcher(
        db_connection=db,
        update_type=UpdateTypes.SMART,
        task_config={
            "stream_batches": True,
            "stream_update_types": ["smart"],
            "concurrent_limit": 1,
            "stream_save_batch_size": 1,
            "max_retries": 1,
            "continue_on_stream_batch_failure": False,
        },
    )
    factory = AsyncMock(return_value=task)
    monkeypatch.setattr(production.UnifiedTaskFactory, "create_task_instance", factory)
    runner = production.DataCollectionProductionUpdater(
        max_workers=1, max_retries=2, retry_delay=0, receipt_dir=None,
    )
    try:
        outcome = await runner.execute_task_with_retry(task.name)
    finally:
        runner.executor.shutdown(wait=True)

    assert verifies == {2: 1}
    assert fetches[1] == 1
    assert saves[1] == 1
    if verdict == "committed":
        assert outcome["status"] == "success"
        assert outcome["attempts"] == 2
        assert fetches == {1: 1, 2: 1, 3: 1}
        assert saves == {1: 1, 2: 1, 3: 1}
        assert outcome["result"]["rows"] == 3
        assert outcome["result"]["saved_batches"] == 3
        assert outcome["result"]["failed_batches"] == 0
    elif verdict == "not_committed":
        assert outcome["status"] == "success"
        assert outcome["attempts"] == 2
        assert fetches == {1: 1, 2: 2, 3: 1}
        assert saves == {1: 1, 2: 2, 3: 1}
        assert outcome["result"]["rows"] == 3
        assert outcome["result"]["saved_batches"] == 3
        assert outcome["result"]["failed_batches"] == 0
    else:
        assert outcome["attempts"] == 1
        assert outcome["result"]["commit_state"] == "ambiguous"
        assert outcome["result"]["retryable"] is False
        assert outcome["result"]["rows"] == 1
        assert outcome["result"]["saved_batches"] == 1
        assert outcome["result"]["failed_batches"] == 2
        assert fetches == {1: 1, 2: 1}


@pytest.mark.asyncio
@pytest.mark.parametrize("use_tinysoft", [False, True])
@pytest.mark.parametrize("verdict", ["committed", "not_committed"])
@pytest.mark.parametrize("concurrency", [1, 2])
async def test_permanent_failure_not_replayed_when_resuming_save_timeout_gap(
    monkeypatch, use_tinysoft, verdict, concurrency
):
    from collections import Counter
    from unittest.mock import AsyncMock
    from alphahome.fetchers.tasks.tinysoft_p0_base import TinySoftP0InfoArrayTask
    from scripts.production.data_updaters.tushare import (
        data_collection_smart_update_production as production,
    )

    import asyncio
    started, finished = asyncio.Event(), asyncio.Event()
    fetches = Counter()
    saves = Counter()
    verifies = Counter()

    class ComboDB(_StreamingDB):
        async def upsert(self, df, target, conflict_columns, update_columns, timestamp_column=None):
            batch_num = df["batch"].item()
            saves[batch_num] += 1
            if batch_num == 2 and saves[batch_num] == 1:
                if concurrency > 1:
                    started.set()
                    await asyncio.wait_for(finished.wait(), timeout=3)
                    await asyncio.sleep(0)
                raise TimeoutError("save ack timeout on batch 2")
            return await super().upsert(df, target, conflict_columns, update_columns, timestamp_column)

        async def verify_saved_rows(self, data, table_name, primary_keys, save_exc=None):
            verifies[data["batch"].item()] += 1
            return verdict

    class GenericCombo(_StreamingBatchFetcherTask):
        def supports_incremental_update(self):
            return True

        async def fetch_batch(self, params, stop_event=None):
            batch = params["batch"]
            fetches[batch] += 1
            if batch == 1:
                if concurrency > 1:
                    await asyncio.wait_for(started.wait(), timeout=3)
                    finished.set()
                raise ValueError("permanent bad batch 1")
            return await super().fetch_batch(params, stop_event)

    class TinySoftCombo(TinySoftP0InfoArrayTask):
        name = "tinysoft_combo_resume"
        table_name = "tinysoft_combo_resume"
        primary_keys = ["batch"]
        schema_def = {
            "batch": {"type": "INTEGER", "constraints": "NOT NULL"},
            "value": {"type": "INTEGER"},
        }
        default_stream_batches = True
        default_stream_update_types = (UpdateTypes.SMART,)
        default_continue_on_stream_batch_failure = True

        def supports_incremental_update(self):
            return True

        async def get_batch_list(self, **kwargs):
            return [1, 2, 3]

        async def prepare_params(self, batch):
            return {"batch": batch}

        async def fetch_batch(self, params, stop_event=None):
            batch = params["batch"]
            fetches[batch] += 1
            if batch == 1:
                if concurrency > 1:
                    await asyncio.wait_for(started.wait(), timeout=3)
                    finished.set()
                raise ValueError("permanent bad batch 1")
            return pd.DataFrame({"batch": [batch], "value": [batch * 10]})

    db = ComboDB()
    if use_tinysoft:
        task = TinySoftCombo(
            db_connection=db,
            api=AsyncMock(),
            update_type=UpdateTypes.SMART,
            task_config={
                "stream_batches": True,
                "stream_update_types": ["smart"],
                "concurrent_limit": concurrency,
                "stream_save_batch_size": 1,
                "max_retries": 1,
                "continue_on_stream_batch_failure": True,
            },
        )
    else:
        task = GenericCombo(
            db_connection=db,
            update_type=UpdateTypes.SMART,
            task_config={
                "stream_batches": True,
                "stream_update_types": ["smart"],
                "concurrent_limit": concurrency,
                "stream_save_batch_size": 1,
                "max_retries": 1,
                "continue_on_stream_batch_failure": True,
            },
        )

    factory = AsyncMock(return_value=task)
    monkeypatch.setattr(production.UnifiedTaskFactory, "create_task_instance", factory)
    runner = production.DataCollectionProductionUpdater(
        max_workers=1, max_retries=2, retry_delay=0, receipt_dir=None,
    )
    try:
        outcome = await runner.execute_task_with_retry(task.name)
        batch_ok = runner.evaluate_batch([task.name], [outcome])
    finally:
        runner.executor.shutdown(wait=True)

    # Batch 1 permanent failure MUST be called only once and never replayed
    assert fetches[1] == 1
    assert saves[1] == 0
    assert verifies == {2: 1}
    assert fetches[3] == 1
    assert saves[3] == 1
    if verdict == "committed":
        assert fetches[2] == 1
        assert saves[2] == 1
    else:
        assert fetches[2] == 2
        assert saves[2] == 2
    assert outcome["attempts"] == 2
    assert outcome["status"] == "partial_success"
    assert outcome["result"]["rows"] == 2
    assert outcome["result"]["saved_batches"] == 2
    assert outcome["result"]["failed_batches"] == 1
    assert batch_ok is False
    assert runner.batch_outcome["blocking_tasks"] == [task.name]


@pytest.mark.asyncio
@pytest.mark.parametrize("ambiguous", [False, True])
async def test_pending_review_item_deduplicated_across_retry_and_blocks_batch(monkeypatch, ambiguous):
    from collections import Counter
    from unittest.mock import AsyncMock
    from alphahome.common.collection_receipt import task_receipt
    from scripts.production.data_updaters.tushare import (
        data_collection_smart_update_production as production,
    )

    fetches = Counter()

    class ReviewAndRetryTask(_StreamingBatchFetcherTask):
        name = "review_and_retry_task"

        def supports_incremental_update(self):
            return True

        async def get_batch_list(self, **kwargs):
            issue = "series_x 2026-11-30 今日已有占位但未入库，请核查"
            self._plan_review_issues = [issue]
            self._plan_review_items = [
                {"task": self.name, "key": "series_x:2026-11-30", "message": issue}
            ]
            return [1]

        async def fetch_batch(self, params, stop_event=None):
            fetches[params["batch"]] += 1
            if not ambiguous and fetches[params["batch"]] == 1:
                raise TimeoutError("transient timeout on attempt 1")
            return await super().fetch_batch(params, stop_event)

    class UncertainDB(_StreamingDB):
        async def upsert(self, *args, **kwargs):
            raise TimeoutError("save result unknown")

    db = UncertainDB() if ambiguous else _StreamingDB()
    task = ReviewAndRetryTask(
        db_connection=db,
        update_type=UpdateTypes.SMART,
        task_config={
            "stream_batches": True,
            "stream_update_types": ["smart"],
            "concurrent_limit": 1,
            "stream_save_batch_size": 1,
            "max_retries": 1,
            "continue_on_stream_batch_failure": True,
        },
    )
    factory = AsyncMock(return_value=task)
    monkeypatch.setattr(production.UnifiedTaskFactory, "create_task_instance", factory)
    runner = production.DataCollectionProductionUpdater(
        max_workers=1, max_retries=2, retry_delay=0, receipt_dir=None,
    )
    try:
        outcome = await runner.execute_task_with_retry(task.name)
        batch_ok = runner.evaluate_batch([task.name], [outcome])
        receipt = task_receipt(outcome)
    finally:
        runner.executor.shutdown(wait=True)

    if ambiguous:
        assert fetches == {1: 1}
        assert not batch_ok
        assert receipt["commit_state"] == "ambiguous"
        assert receipt["pending_review_count"] == 1
        assert receipt["failed_batches"] == 2
        assert outcome["result"]["runtime_failed_batches"] == 1
        return
    assert fetches == {1: 2}
    assert outcome["attempts"] == 2
    assert outcome["status"] == "partial_success"
    assert outcome["result"]["rows"] == 1
    assert outcome["result"]["saved_batches"] == 1
    assert outcome["result"]["pending_review_count"] == 1
    assert outcome["result"]["failed_batches"] == 1
    assert len(outcome["result"]["pending_review_items"]) == 1
    assert receipt["pending_review_count"] == 1
    assert receipt["failed_batches"] == 1
    assert batch_ok is False
    assert runner.batch_outcome["blocking_tasks"] == [task.name]


@pytest.mark.asyncio
async def test_empty_select_without_termination_proof_returns_ambiguous():
    class BareEmptyDB(_StreamingDB):
        async def fetch(self, sql, *args):
            return []

    task = _StreamingBatchFetcherTask(
        db_connection=BareEmptyDB(), update_type=UpdateTypes.FULL
    )
    frame = pd.DataFrame({"batch": [2], "value": [20]})
    verdict = await task._verify_stream_save_commit(
        frame, [2], save_exc=TimeoutError("ack lost")
    )
    assert verdict == "ambiguous"


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["cancel", "save_error"])
async def test_resume_preserves_all_committed_rows_on_cancel_or_save_failure(monkeypatch, mode):
    import asyncio
    from collections import Counter
    from unittest.mock import AsyncMock
    from scripts.production.data_updaters.tushare import (
        data_collection_smart_update_production as production,
    )

    fetches = Counter()

    class PartialResumeDB(_StreamingDB):
        async def upsert(self, df, target, conflict_columns, update_columns, timestamp_column=None):
            batch_num = df["batch"].item()
            if mode == "save_error" and batch_num == 3:
                raise TimeoutError("db save lost")
            return await super().upsert(df, target, conflict_columns, update_columns, timestamp_column)

    class ResumeEdgeFetcher(_StreamingBatchFetcherTask):
        def supports_incremental_update(self):
            return True

        async def fetch_batch(self, params, stop_event=None):
            batch = params["batch"]
            fetches[batch] += 1
            if batch in (2, 3) and fetches[batch] == 1:
                raise TimeoutError("initial transient")
            if mode == "cancel" and batch == 3 and fetches[batch] == 2:
                raise asyncio.CancelledError("stop during resume")
            return await super().fetch_batch(params, stop_event)

    db = PartialResumeDB()
    task = ResumeEdgeFetcher(
        db_connection=db,
        update_type=UpdateTypes.SMART,
        task_config={
            "stream_batches": True,
            "stream_update_types": ["smart"],
            "concurrent_limit": 1,
            "stream_save_batch_size": 1,
            "max_retries": 1,
            "continue_on_stream_batch_failure": True,
        },
    )
    factory = AsyncMock(return_value=task)
    monkeypatch.setattr(production.UnifiedTaskFactory, "create_task_instance", factory)
    runner = production.DataCollectionProductionUpdater(
        max_workers=1, max_retries=2, retry_delay=0, receipt_dir=None,
    )
    try:
        outcome = await runner.execute_task_with_retry(task.name)
    finally:
        runner.executor.shutdown(wait=True)

    assert fetches[1] == 1  # Batch 1 never re-fetched
    assert outcome["attempts"] == 2
    assert outcome["result"]["rows"] == 2  # Batch 1 + Batch 2 committed
    assert outcome["result"]["saved_batches"] == 2
    assert outcome["result"]["failed_batches"] >= 1
    assert outcome["status"] == ("cancelled" if mode == "cancel" else "partial_success")


@pytest.mark.asyncio
async def test_tinysoft_task_resume_closes_api_resource():
    from unittest.mock import AsyncMock
    from alphahome.fetchers.sources.tinysoft.tinysoft_task import TinySoftTask

    class DummyTinySoft(TinySoftTask):
        name = "dummy_ts_resume"
        table_name = "dummy_ts_resume"
        primary_keys = ["batch"]

        async def get_batch_list(self, **kwargs):
            return [1]

        async def fetch_batch(self, params, stop_event=None):
            return pd.DataFrame()

    api = AsyncMock()
    api.close = AsyncMock()
    task = DummyTinySoft(db_connection=_StreamingDB(), api=api)
    task._stream_retry_state = ([1], {})
    await task.resume_failed_stream_batches()
    api.close.assert_awaited_once()

@pytest.mark.asyncio
@pytest.mark.parametrize("previous", [2_000_000_000, 2_000_000_001])
async def test_row_equality_and_idle_pid_are_not_commit_evidence(previous):
    class OldRowDB(_StreamingDB):
        last_write_backend_pid = 12345

        async def fetch(self, sql, *args):
            if "pg_stat_activity" in sql:
                return [{"state": "idle", "xact_start": None}]
            return [{"batch": 2, "value": previous}]

    task = _StreamingBatchFetcherTask(db_connection=OldRowDB(), update_type=UpdateTypes.FULL)
    frame = pd.DataFrame({"batch": [2], "value": [2_000_000_001]})
    verdict = await task._verify_stream_save_commit(frame, [2], save_exc=TimeoutError())
    assert verdict == "ambiguous"


@pytest.mark.asyncio
async def test_stream_verification_never_uses_setup_commit_or_partial_write():
    from alphahome.common.stream_commit import WriteEvidence
    from unittest.mock import AsyncMock

    db = _StreamingDB()
    db.fetch = AsyncMock(return_value=[{"outcome": "committed"}])
    task = _StreamingBatchFetcherTask(db_connection=db, update_type=UpdateTypes.FULL)
    error = TimeoutError()
    frame = pd.DataFrame({"batch": [2], "value": [20]})
    for evidence in (WriteEvidence(["123"]), WriteEvidence(["123", "124"], error)):
        verdict = await task._verify_stream_save_commit(
            frame, [2], save_exc=error, evidence=evidence,
        )
        assert verdict == "ambiguous"
    db.fetch.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("wait_for_save", [True, False])
async def test_stream_confirmed_commit_with_concurrent_empty_batch(wait_for_save):
    import asyncio

    saved = asyncio.Event()

    class DB(_StreamingDB):
        async def upsert(self, df, *args, **kwargs):
            await super().upsert(df, *args, **kwargs)
            saved.set()
            raise TimeoutError("lost acknowledgement")

        async def verify_saved_rows(self, *args, **kwargs):
            return "committed"

    class Task(_StreamingBatchFetcherTask):
        def supports_incremental_update(self):
            return True

        async def get_batch_list(self, **kwargs):
            return [1, 2]

        async def fetch_batch(self, params, stop_event=None):
            if params["batch"] == 2:
                if wait_for_save:
                    await asyncio.wait_for(saved.wait(), timeout=2)
                return pd.DataFrame()
            return await super().fetch_batch(params, stop_event)

    db = DB()
    task = Task(db_connection=db, update_type=UpdateTypes.SMART, task_config={
        "stream_batches": True, "stream_update_types": ["smart"], "concurrent_limit": 2,
        "stream_save_batch_size": 1, "continue_on_stream_batch_failure": True,
    })
    result = await task.execute()
    assert result["status"] == "success"
    assert result["commit_state"] == "committed"
    assert result["empty_batches"] == result["saved_batches"] == len(db.saved_chunks) == 1
    assert result["failed_batches"] == 0
    assert not task._stream_retry_state
