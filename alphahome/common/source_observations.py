"""New system observations; never retroactive public-release certification."""
import json

CREATE_SQL = """
CREATE TABLE IF NOT EXISTS tushare.financial_source_observation (
    observation_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_table text NOT NULL,
    business_key jsonb NOT NULL,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    writer_timezone text NOT NULL,
    payload_hash text NOT NULL,
    payload jsonb NOT NULL,
    observation_role text NOT NULL CHECK (observation_role IN ('incoming_received','pre_change_retained_snapshot')),
    availability_basis text NOT NULL DEFAULT 'system_observed_not_publication',
    CHECK (availability_basis = 'system_observed_not_publication')
)
"""


def _payload_sql(alias, columns):
    """Keep PostgreSQL's 100-argument limit independent of source width."""
    pairs = [
        "'" + column.replace("'", "''") + "'," + alias + '."'
        + column.replace('"', '""') + '"'
        for column in columns
    ]
    chunks = [
        'jsonb_build_object(' + ', '.join(pairs[start:start + 50]) + ')'
        for start in range(0, len(pairs), 50)
    ]
    return '(' + ' || '.join(chunks) + ')' if chunks else "'{}'::jsonb"


async def record_financial_observations(connection, *, target, resolved_table, temp_table,
                                      columns, primary_keys, timestamp_column,
                                      received_versions=None, selected_flags=None):
    """Archive changed source values in the SAME transaction as their upsert.

    Initial retained values are seen now, not assigned an earlier receipt. An
    absent archive table aborts instead of silently certifying missing history.
    No schema creation occurs during ingestion.
    """
    if not getattr(target, 'archive_source_versions', False):
        return
    if not primary_keys or not set(primary_keys).issubset(columns):
        raise ValueError('source_observation_key_required')
    join=' AND '.join(f'old."{key}"=incoming."{key}"' for key in primary_keys)
    payload_columns = [col for col in columns if col != timestamp_column]
    incoming = _payload_sql('incoming', payload_columns)
    retained = _payload_sql('old', payload_columns)
    key_sql = _payload_sql('incoming', primary_keys)
    flag_join = ''
    archived = 'incoming_payload'
    flag_select = ''
    if getattr(target, 'financial_revision_flag', None):
        if not selected_flags or list(primary_keys) != ['ts_code', 'end_date', 'f_ann_date']:
            raise ValueError('financial_source_revision_metadata_missing')
        # Serialize the preflight and write across independent SMART / FULL
        # batches. An initial payload cannot replace a different retained row,
        # including legacy rows whose historical flag is unknown.
        await connection.execute('SELECT pg_advisory_xact_lock(hashtext($1))', resolved_table)
        await connection.execute(f"""
            CREATE TEMP TABLE "{temp_table}_flags" ON COMMIT DROP AS
            SELECT * FROM jsonb_to_recordset($1::jsonb)
            AS f(ts_code text,end_date date,f_ann_date date,update_flag text,issuer_verified boolean)
        """, selected_flags)
        flag_join = f' LEFT JOIN "{temp_table}_flags" f ON ' + ' AND '.join(
            f'f."{key}"=incoming."{key}"' for key in primary_keys
        )
        problem = await connection.fetchrow(f"""
            SELECT incoming.ts_code, incoming.end_date, incoming.f_ann_date, f.update_flag
            FROM "{temp_table}" incoming LEFT JOIN {resolved_table} old ON {join}
            {flag_join}
            WHERE f.update_flag IS NULL OR f.update_flag NOT IN ('0','1')
               OR (old.ts_code IS NOT NULL AND f.update_flag='0' AND NOT coalesce(f.issuer_verified,false)
                   AND {retained} IS DISTINCT FROM {incoming})
            LIMIT 1
        """)
        if problem:
            raise ValueError(f'financial_initial_overwrite_or_missing_flag: {dict(problem)}')
        flag_select = ', f.update_flag AS selected_flag'
        archived = "incoming_payload || jsonb_build_object('update_flag',selected_flag)"
    sql=f"""
        WITH changed AS MATERIALIZED (
            SELECT {key_sql} AS business_key,{incoming} AS incoming_payload,
                   CASE WHEN old."{primary_keys[0]}" IS NOT NULL THEN {retained} END AS retained_payload
                   {flag_select}
            FROM "{temp_table}" incoming LEFT JOIN {resolved_table} old ON {join}
            {flag_join}
            WHERE old."{primary_keys[0]}" IS NULL OR {retained} IS DISTINCT FROM {incoming}
        ), observations AS (
            SELECT business_key,{archived} AS payload,'incoming_received' AS role FROM changed
            UNION ALL
            SELECT business_key,retained_payload,'pre_change_retained_snapshot' FROM changed WHERE retained_payload IS NOT NULL
        )
        INSERT INTO tushare.financial_source_observation
            (source_table,business_key,writer_timezone,payload_hash,payload,observation_role)
        SELECT $1,business_key,current_setting('TimeZone'),md5(payload::text),payload,role FROM observations
    """
    await connection.execute(sql, resolved_table)
    if received_versions:
        records = []
        for payload in received_versions:
            if not all(key in payload and payload[key] is not None for key in primary_keys):
                raise ValueError('source_observation_received_key_required')
            records.append({'business_key': {key: payload[key] for key in primary_keys}, 'payload': payload})
        await connection.execute("""
            INSERT INTO tushare.financial_source_observation
                (source_table,business_key,writer_timezone,payload_hash,payload,observation_role)
            SELECT $1,item->'business_key',current_setting('TimeZone'),
                   md5((item->'payload')::text),item->'payload','incoming_received'
            FROM jsonb_array_elements($2::jsonb) AS item
        """, resolved_table, json.dumps(records, ensure_ascii=False, allow_nan=False))
