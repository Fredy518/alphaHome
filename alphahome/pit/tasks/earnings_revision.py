from alphahome.common.task_system.task_decorator import task_register
from alphahome.pit.base.pit_task import PITTask, PITTaskContract
from alphahome.pit.pit_earnings_revision_manager import (
    KEYS,
    TABLE,
    PITEarningsRevisionManager,
)


@task_register()
class PITEarningsRevisionTask(PITTask):
    name = TABLE
    table_name = TABLE
    description = "指数与申万一级行业同机构盈利修正率及广度（月末）"
    contract = PITTaskContract(
        task_name=name,
        domain="earnings_revision",
        source_tables=(
            "rawdata.stock_report_rc",
            "rawdata.index_weight",
            "rawdata.index_swmember",
        ),
        output_table="pit." + TABLE,
        pit_time_key="obs_date",
        primary_keys=KEYS,
        dependencies=(),
        supported_modes=("incremental", "full_backfill", "manual_range", "audit_only"),
        manager_class=PITEarningsRevisionManager,
        audit_entity_keys=KEYS[1:],
        audit_denominator="matched_index_or_sw_l1_months",
    )
