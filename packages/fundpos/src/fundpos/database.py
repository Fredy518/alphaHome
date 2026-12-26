from __future__ import annotations

import hashlib
import json
import math
import os
import re
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pandas as pd
import psycopg

from .config import Settings
from .constants import ASSETS, FIXED_INCOME_ASSETS, FIXED_INCOME_OUTPUTS
from .data import DataBundle
from .errors import DataUnavailable, ProtocolError
from .storage import file_hash, frame_hash


def _json(value):
    return json.dumps(_json_value(value), ensure_ascii=False, allow_nan=False, default=str)


def _missing(value) -> bool:
    if value is None:
        return True
    if isinstance(value, (dict, list, tuple, set)):
        return False
    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):
        return False


def _json_value(value):
    if _missing(value):
        return None
    if isinstance(value, dict):
        return {str(key): _json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_json_value(item) for item in value]
    if isinstance(value, (pd.Timestamp, Path)):
        return str(value)
    if hasattr(value, "tolist") and callable(value.tolist):
        converted = value.tolist()
        if converted is not value:
            return _json_value(converted)
    if hasattr(value, "item") and callable(value.item):
        return _json_value(value.item())
    return value


def _db_value(value):
    if _missing(value):
        return None
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    if hasattr(value, "item") and callable(value.item):
        return value.item()
    return value


_OWNER_EXCEPTION_REQUIRED = {
    "authorized",
    "authorization_type",
    "authorized_at",
    "policy_version",
    "policy_sha256",
    "reason",
    "waived_gates",
    "allow_partial_groups",
}


def _owner_exception(payload):
    """Validate an explicit project-owner acceptance exception.

    The exception changes publication governance only. It never rewrites source
    metrics, evidence grades, or the final-holdout flag.
    """
    if payload is None:
        return None
    if not isinstance(payload, dict):
        raise ProtocolError("acceptance_override must be an object")
    missing = _OWNER_EXCEPTION_REQUIRED - payload.keys()
    if missing:
        raise ProtocolError(
            "Incomplete project-owner acceptance override: "
            + ", ".join(sorted(missing))
        )
    if payload["authorized"] is not True:
        raise ProtocolError("Project-owner acceptance override is not authorized")
    if payload["authorization_type"] != "project_owner_explicit":
        raise ProtocolError("Unsupported acceptance override authority")
    if not isinstance(payload["waived_gates"], list) or not payload["waived_gates"]:
        raise ProtocolError("Acceptance override must list waived gates")
    if not isinstance(payload["allow_partial_groups"], bool):
        raise ProtocolError("allow_partial_groups must be boolean")
    return payload


def _exposure_quality(row, asset: str):
    if asset in {"hk", *ASSETS[3:]}:
        return row.get("stock_quality")
    if asset == "convertible_bond":
        quality = row.get("cbond_quality")
        if row.get("cbond_reliability") not in {
            None,
            "agreement_qualified",
            "disclosure_consistent_proxy_qualified",
        }:
            return "diagnostic"
        return quality
    return row.get(f"{asset}_quality")


FIXED_INCOME_FAMILIES = frozenset({"fixed_income_plus", "convertible_dominant"})
COVERED_ESTIMATE_STATUSES = frozenset({"ok", "degraded"})
SCENARIO_ASSETS = frozenset({
    *FIXED_INCOME_ASSETS, *FIXED_INCOME_OUTPUTS,
    "stock_weight", "a_stock_weight", "gross_assets", "non_equity",
})


def _validate_scenario(values, estimate, *, primary, code, count):
    """Check the model's native vector, or an older compact scenario export."""
    if not values or not SCENARIO_ASSETS.issuperset(values):
        raise DataUnavailable("RUN_SCHEMA", "Missing or unknown primary scenario assets")
    if not all(math.isfinite(v) for v in values.values()):
        raise DataUnavailable("RUN_SCHEMA", "Non-finite scenario exposure")
    # Modern runs persist the complete model vector even if the public cash,
    # financing and ordinary bond estimates are deliberately suppressed.
    declared = estimate.get("scenario_count")
    if not _missing(declared) and not _same_value(declared, count):
        raise DataUnavailable("RUN_SCHEMA", "Financing scenario count differs from estimate")
    if "model_cash" in estimate or not _missing(declared):
        if code not in {"no_financing", "last_disclosed", "last_disclosed_leverage",
                        "estimated_financing", "contract_upper"}:
            raise DataUnavailable("RUN_SCHEMA", "Unknown financing scenario")
        if set(values) != SCENARIO_ASSETS:
            raise DataUnavailable("RUN_SCHEMA", "Incomplete financing scenario vector")
    elif not {"cash", "stock_weight", "convertible_bond"}.intersection(values):
        raise DataUnavailable("RUN_SCHEMA", "Missing core scenario exposure")
    if primary:
        for asset, value in values.items():
            for key in (asset, "model_" + asset):
                reference = estimate.get(key)
                if not _missing(reference) and not _same_value(value, reference, tolerance=1e-9):
                    raise DataUnavailable("RUN_SCHEMA", f"Inconsistent primary scenario: {asset}")


def _normalize_primary_scenario(value) -> str | None:
    if _missing(value):
        return None
    text = str(value).strip()
    return text or None


def _scenario_exposure_records(
    scenarios: pd.DataFrame, estimates: pd.DataFrame, *, require_complete: bool = False
) -> list[dict]:
    """Normalize successful financing scenarios to a database long table."""

    covered_products = {
        str(row["master_code"])
        for row in estimates.to_dict("records")
        if row.get("status") in COVERED_ESTIMATE_STATUSES
    }
    if scenarios.empty:
        if require_complete and covered_products:
            raise DataUnavailable(
                "RUN_INCOMPLETE",
                "fixed-income runs require non-empty scenarios.parquet",
            )
        return []
    by_product = {str(row["master_code"]): row for row in estimates.to_dict("records")}
    primary_by_product = {
        key: _normalize_primary_scenario(row.get("primary_scenario"))
        for key, row in by_product.items()
    }
    scenario_codes = {
        str(product_id): set(group["scenario"].astype(str))
        for product_id, group in scenarios.groupby("master_code")
    }
    if require_complete:
        missing_products = sorted(covered_products - set(scenario_codes))
        if missing_products:
            raise DataUnavailable(
                "RUN_SCHEMA",
                "Missing financing scenarios for covered products: "
                + ", ".join(missing_products[:5]),
            )
        missing_primary = sorted(
            product_id
            for product_id in covered_products
            if not primary_by_product.get(product_id)
            or primary_by_product[product_id] not in scenario_codes.get(product_id, set())
        )
        if missing_primary:
            raise DataUnavailable(
                "RUN_SCHEMA",
                "Missing primary financing scenario for: " + ", ".join(missing_primary[:5]),
            )
    invalid_primary = sorted(
        product_id
        for product_id, codes in scenario_codes.items()
        if not primary_by_product.get(product_id)
        or primary_by_product[product_id] not in codes
    )
    if invalid_primary:
        raise DataUnavailable(
            "RUN_SCHEMA",
            "Missing primary financing scenario for: " + ", ".join(invalid_primary[:5]),
        )
    identity_columns = {
        "fund_code",
        "master_code",
        "valuation_date",
        "scenario",
    }
    records = []
    if set(scenarios) - identity_columns - SCENARIO_ASSETS:
        raise DataUnavailable("RUN_SCHEMA", "Unknown financing scenario asset")
    primary_products_with_exposures: set[str] = set()
    for row in scenarios.to_dict("records"):
        product_id = str(row["master_code"])
        scenario_code = str(row["scenario"])
        if (product_id not in covered_products or _missing(row["fund_code"])
                or str(row["fund_code"]) != str(by_product[product_id]["fund_code"])
                or _missing(row["scenario"]) or not scenario_code.strip()):
            raise DataUnavailable("RUN_SCHEMA", "Scenario product or representative share mismatch")
        is_primary = primary_by_product.get(product_id) == scenario_code
        values = {}
        for asset_code, value in row.items():
            if asset_code in identity_columns:
                continue
            if _missing(value) or isinstance(value, bool):
                raise DataUnavailable("RUN_SCHEMA", "Invalid primary or alternative scenario value")
            try:
                exposure = float(value)
            except (TypeError, ValueError, OverflowError) as exc:
                raise DataUnavailable(
                    "RUN_SCHEMA",
                    f"Non-numeric scenario value: {scenario_code}/{asset_code}",
                ) from exc
            values[asset_code] = exposure
            if is_primary:
                primary_products_with_exposures.add(product_id)
            records.append(
                {
                    "valuation_date": row["valuation_date"],
                    "product_id": product_id,
                    "scenario_code": scenario_code,
                    "asset_code": str(asset_code),
                    "denominator": "fund_nav",
                    "exposure": exposure,
                    "is_primary": is_primary,
                    "diagnostic_only": True,
                }
            )
        _validate_scenario(values, by_product[product_id], primary=is_primary,
                           code=scenario_code, count=len(scenario_codes[product_id]))
    required_primary = covered_products if require_complete else set(scenario_codes)
    missing_primary_exposures = sorted(required_primary - primary_products_with_exposures)
    if missing_primary_exposures:
        raise DataUnavailable(
            "RUN_SCHEMA",
            "Missing primary financing scenario exposures for: "
            + ", ".join(missing_primary_exposures[:5]),
        )
    return records


def _fetch_frame(cursor, sql: str, parameters=()) -> pd.DataFrame:
    cursor.execute(sql, parameters)
    columns = [column.name for column in cursor.description]
    return pd.DataFrame(cursor.fetchall(), columns=columns)


def _same_value(left, right, *, tolerance=1e-12) -> bool:
    if _missing(left) and _missing(right):
        return True
    if _missing(left) or _missing(right):
        return False
    if isinstance(left, bool) or isinstance(right, bool):
        return bool(left) == bool(right)
    if isinstance(left, (int, float, Decimal)) and isinstance(
        right, (int, float, Decimal)
    ):
        left_number, right_number = float(left), float(right)
        return abs(left_number - right_number) <= tolerance * max(
            1.0, abs(left_number), abs(right_number)
        )
    if isinstance(left, (date, datetime, pd.Timestamp)) or isinstance(
        right, (date, datetime, pd.Timestamp)
    ):
        return str(left)[:19] == str(right)[:19] or str(left)[:10] == str(right)[:10]
    left_text, right_text = str(left), str(right)
    if re.match(r"^\d{4}-\d{2}-\d{2}", left_text) and re.match(
        r"^\d{4}-\d{2}-\d{2}", right_text
    ):
        return left_text[:19] == right_text[:19] or left_text[:10] == right_text[:10]
    return left_text == right_text


def _compare_frames(
    expected: pd.DataFrame,
    actual: pd.DataFrame,
    *,
    keys: list[str],
    columns: list[str],
) -> dict:
    def keyed(frame):
        result = {}
        for row in frame.to_dict("records"):
            key = tuple(str(row[name])[:10] if name.endswith("date") else str(row[name]) for name in keys)
            result[key] = row
        return result

    expected_rows, actual_rows = keyed(expected), keyed(actual)
    missing = sorted(set(expected_rows) - set(actual_rows))
    extra = sorted(set(actual_rows) - set(expected_rows))
    mismatches = []
    for key in sorted(set(expected_rows) & set(actual_rows)):
        for column in columns:
            left, right = expected_rows[key].get(column), actual_rows[key].get(column)
            if not _same_value(left, right):
                mismatches.append(
                    {
                        "key": list(key),
                        "column": column,
                        "local": _json_value(left),
                        "database": _json_value(right),
                    }
                )
    return {
        "expected_rows": len(expected_rows),
        "actual_rows": len(actual_rows),
        "missing_rows": len(missing),
        "extra_rows": len(extra),
        "value_mismatches": len(mismatches),
        "examples": [
            *({"kind": "missing", "key": list(key)} for key in missing[:3]),
            *({"kind": "extra", "key": list(key)} for key in extra[:3]),
            *mismatches[:4],
        ],
    }


def _identity_digest(value) -> str:
    payload = json.dumps(_json_value(value), sort_keys=True, ensure_ascii=False, allow_nan=False)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _product_scope(frame: pd.DataFrame) -> str:
    fields = ["master_code", "fund_code", "category"]
    if frame.empty or frame[fields].isna().any().any():
        raise DataUnavailable("RUN_SCHEMA", "Each run needs a nonempty, identified product scope")
    return _identity_digest(sorted(frame[fields].astype(str).itertuples(index=False, name=None)))


def _run_identity(manifest, product_scope, protocol_sha256):
    """The same upstream files alone do not identify estimates or their publication rights."""
    return _identity_digest({
        "identity_version": 2,
        "valuation_date": manifest["valuation_date"],
        "information_cutoff": manifest["information_cutoff"],
        "model_family": manifest.get("model_family", "equity"),
        "scope_version": manifest.get("scope_version", "configured"),
        "config_hash": manifest["config_hash"],
        "input_hash": manifest["input_hash"],
        "code_hash": manifest["code_hash"],
        "previous_state_hash": manifest.get("previous_state_hash") or "none",
        "product_scope": product_scope,
        "frozen_scope": manifest.get("frozen_scope_audit"),
        "formal_publication": bool(manifest.get("formal_publication")),
        "acceptance_id": manifest.get("acceptance_id"),
        "final_holdout_opened": bool(manifest.get("final_holdout_opened")),
        "acceptance_override": manifest.get("acceptance_override"),
        "protocol_sha256": protocol_sha256,
    })


class FundposDatabase:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.schema = settings.values.get("database", {}).get("schema", "fundpos")
        if self.schema != "fundpos":
            raise ValueError("Only the reviewed fundpos schema is supported")

    def connect(self, *, read_only=False, migration=False):
        path = Path(self.settings.values["data"]["alphahome_config"]).expanduser()
        config = json.loads(path.read_text(encoding="utf-8-sig")) if path.exists() else {}
        if migration:
            dsn = os.environ.get("FUNDPOS_MIGRATION_DATABASE_URL") or config.get(
                "fundpos_migration_database", {}
            ).get("url")
        elif read_only:
            dsn = (
                os.environ.get("FUNDPOS_READ_DATABASE_URL")
                or os.environ.get("FUNDPOS_DATABASE_URL")
                or config.get("database", {}).get("url")
            )
        else:
            dsn = os.environ.get("FUNDPOS_WRITE_DATABASE_URL") or config.get(
                "fundpos_database", {}
            ).get("url")
        if not dsn:
            code = (
                "NO_FUNDPOS_MIGRATION_CONFIG"
                if migration
                else ("NO_DATABASE_CONFIG" if read_only else "NO_FUNDPOS_WRITE_CONFIG")
            )
            raise DataUnavailable(
                code,
                "Use a separate fundpos migration/write connection; source access remains read-only",
            )
        timeout = self.settings.values.get("database", {}).get("statement_timeout_seconds", 60)
        return psycopg.connect(dsn, connect_timeout=10,
            options=f"-c default_transaction_read_only={'on' if read_only else 'off'} -c statement_timeout={int(timeout*1000)}")

    @property
    def migration_files(self):
        directory = self.settings.root / self.settings.values.get("database", {}).get("migrations_dir", "migrations")
        return sorted(directory.glob("[0-9][0-9][0-9]_*.sql"))

    def migration_plan(self):
        applied = {}
        with self.connect(read_only=True) as connection, connection.cursor() as cursor:
            cursor.execute("SELECT to_regclass('fundpos.schema_migration')")
            if cursor.fetchone()[0]:
                cursor.execute("SELECT version,sha256 FROM fundpos.schema_migration")
                applied = dict(cursor.fetchall())
        rows = []
        for path in self.migration_files:
            digest = file_hash(path)
            status = "pending" if path.name not in applied else ("applied" if applied[path.name] == digest else "hash_mismatch")
            rows.append({"version": path.name, "sha256": digest, "status": status})
        return rows

    def apply_migrations(self):
        plan = self.migration_plan()
        if any(x["status"] == "hash_mismatch" for x in plan):
            raise ProtocolError("Applied migration hash differs from local file")
        lock = int(self.settings.values.get("database", {}).get("lock_key", 66757110))
        with self.connect(migration=True) as connection:
            with connection.transaction(), connection.cursor() as cursor:
                cursor.execute("SELECT pg_advisory_xact_lock(%s)", (lock,))
                for item in plan:
                    if item["status"] == "pending":
                        path = self.settings.root / self.settings.values.get("database", {}).get("migrations_dir", "migrations") / item["version"]
                        cursor.execute(path.read_text(encoding="utf8"))
                        cursor.execute("INSERT INTO fundpos.schema_migration(version,sha256) VALUES(%s,%s)",
                                       (item["version"], item["sha256"]))
        return self.migration_plan()

    def preflight_run(self, run: Path):
        manifest_path = run / "manifest.json"
        estimates_path = run / "estimates.parquet"
        aggregates_path = run / "aggregates.parquet"
        if not all(p.exists() for p in (manifest_path, estimates_path, aggregates_path)):
            raise DataUnavailable("RUN_INCOMPLETE", "manifest, estimates and aggregates required")
        manifest = json.loads(manifest_path.read_text(encoding="utf8"))
        estimates, aggregates = pd.read_parquet(estimates_path), pd.read_parquet(aggregates_path)
        required = {"fund_code", "master_code", "valuation_date", "status", "category"}
        if not required.issubset(estimates) or estimates.duplicated(["master_code", "valuation_date"]).any():
            raise DataUnavailable("RUN_SCHEMA", "Unique product/date estimates required")
        if estimates.valuation_date.isna().any() or not estimates.valuation_date.eq(manifest["valuation_date"]).all():
            raise DataUnavailable("RUN_DATE_MISMATCH", manifest["valuation_date"])
        aggregate_keys = {"valuation_date", "category", "weighting", "status"}
        if not aggregate_keys.issubset(aggregates) or aggregates.duplicated(
            ["valuation_date", "category", "weighting"]
        ).any():
            raise DataUnavailable("RUN_SCHEMA", "Unique date/category/weighting groups required")
        if (aggregates.valuation_date.isna().any()
                or not aggregates.valuation_date.eq(manifest["valuation_date"]).all()):
            raise DataUnavailable("RUN_DATE_MISMATCH", "Aggregate date differs from run valuation date")
        family = manifest.get("model_family", "equity")
        scenario_path = run / "scenarios.parquet"
        fixed_income = family in FIXED_INCOME_FAMILIES
        if fixed_income and not scenario_path.exists():
            raise DataUnavailable(
                "RUN_INCOMPLETE", "fixed-income runs require scenarios.parquet"
            )
        scenarios = (
            pd.read_parquet(scenario_path)
            if scenario_path.exists()
            else pd.DataFrame()
        )
        covered_products = {
            str(row["master_code"])
            for row in estimates.to_dict("records")
            if row.get("status") in COVERED_ESTIMATE_STATUSES
        }
        if fixed_income and scenarios.empty and (
            manifest.get("formal_publication", False) or covered_products
        ):
            raise DataUnavailable(
                "RUN_INCOMPLETE", "fixed-income runs require non-empty scenarios.parquet"
            )
        if not scenarios.empty:
            scenario_keys = {
                "fund_code",
                "master_code",
                "valuation_date",
                "scenario",
            }
            if (not scenario_keys.issubset(scenarios)
                    or scenarios[list(scenario_keys)].isna().any().any() or scenarios.duplicated(
                ["master_code", "valuation_date", "scenario"]
            ).any()):
                raise DataUnavailable(
                    "RUN_SCHEMA", "Unique product/date/financing scenarios required"
                )
            if not scenarios.valuation_date.eq(manifest["valuation_date"]).all():
                raise DataUnavailable("RUN_DATE_MISMATCH", manifest["valuation_date"])
        _scenario_exposure_records(
            scenarios, estimates, require_complete=fixed_income
        )
        assets = (
            FIXED_INCOME_OUTPUTS
            if fixed_income
            else ASSETS
        )
        missing_assets = [a for a in assets if a not in estimates]
        if missing_assets:
            raise DataUnavailable("RUN_SCHEMA", ", ".join(missing_assets))
        legacy_identity = "|".join(str(manifest.get(k)) for k in
            ("valuation_date", "information_cutoff", "model_family", "scope_version",
             "config_hash", "input_hash", "code_hash"))
        protocol_filename = manifest.get("protocol_file") or {
            "fixed_income_plus": "v3_validation_protocol.json",
            "convertible_dominant": self.settings.values.get("convertible_dominant", {}).get(
                "protocol_file", "v3_convertible_dominant_protocol.json"
            ),
        }.get(family, "validation_protocol.json")
        protocol_hash = file_hash(self.settings.root / "config" / protocol_filename)
        product_scope = _product_scope(estimates)
        logical_key = _run_identity(manifest, product_scope, protocol_hash)
        return {
            "manifest": manifest,
            "estimates": estimates,
            "aggregates": aggregates,
            "scenarios": scenarios,
            "assets": assets,
            "logical_run_key": logical_key,
            "legacy_run_key": hashlib.sha256(legacy_identity.encode()).hexdigest(),
            "requested_run_id": manifest["run_id"],
            "product_scope_sha256": product_scope,
            "protocol_sha256": protocol_hash,
            "manifest_sha256": file_hash(manifest_path),
            "estimate_rows": len(estimates),
            "aggregate_rows": len(aggregates),
            "scenario_rows": len(scenarios),
        }

    def _ingest_snapshot_evidence(
        self, cursor, run_id, manifest, estimates, run_evidence
    ):
        snapshot_value = manifest.get("provenance", {}).get("snapshot_path")
        if not snapshot_value:
            return {"snapshot_tables": 0, "disclosure_reports": 0, "holdings": 0}
        snapshot = Path(snapshot_value)
        if not (snapshot / "manifest.json").exists():
            raise DataUnavailable("SNAPSHOT_MISSING", str(snapshot))
        bundle = DataBundle.load(snapshot)
        if bundle.fingerprint != manifest["input_hash"]:
            raise DataUnavailable("SNAPSHOT_RUN_MISMATCH", bundle.fingerprint)
        snapshot_manifest = json.loads((snapshot / "manifest.json").read_text(encoding="utf8"))
        evidence_ids = {}
        for table, digest in snapshot_manifest["files"].items():
            evidence_id = f"input:{table}:{digest}"
            evidence_ids[table] = evidence_id
            self._upsert_evidence_snapshot(
                cursor,
                evidence_id=evidence_id,
                evidence_type=f"normalized_{table}",
                source_name=manifest.get("provenance", {}).get(
                    "provider", "local_snapshot"
                ),
                source_uri=manifest.get("provenance", {}).get("provider"),
                content_sha256=digest,
                first_observed_at=manifest.get("provenance", {}).get("loaded_at"),
                normalization_version="v3",
                local_path=str((snapshot / f"{table}.parquet").resolve()),
                metadata={"snapshot_fingerprint": bundle.fingerprint},
            )
            cursor.execute(
                """INSERT INTO fundpos.run_evidence(run_id,evidence_id,evidence_role)
                VALUES(%s,%s,'normalized_input') ON CONFLICT DO NOTHING""",
                (run_id, evidence_id),
            )

        scope_version = manifest.get("scope_version", "configured")
        for row in estimates.to_dict("records"):
            pools = []
            if not _missing(row.get("contract_pool")) and bool(row.get("contract_pool")):
                pools.append("contract_pool")
            if not _missing(row.get("style_pool")) and bool(row.get("style_pool")):
                pools.append("style_pool")
            if not _missing(row.get("comparison_group")):
                pools.append(str(row["comparison_group"]))
            if not pools:
                pools.append("configured_scope")
            reasons = [value for value in str(row.get("reason") or "").split(";") if value]
            for pool in pools:
                cursor.execute(
                    """INSERT INTO fundpos.product_scope_history
                    (scope_version,product_id,representative_share,category,pool_kind,
                     valid_from,available_at,evidence_id,quality_status,reasons)
                    VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
                    ON CONFLICT (scope_version,product_id,pool_kind,valid_from)
                    DO UPDATE SET
                        representative_share=EXCLUDED.representative_share,
                        category=EXCLUDED.category,
                        evidence_id=EXCLUDED.evidence_id,
                        quality_status=EXCLUDED.quality_status,
                        reasons=EXCLUDED.reasons""",
                    (
                        scope_version,
                        row["master_code"],
                        row["fund_code"],
                        row["category"],
                        pool,
                        row["valuation_date"],
                        manifest["information_cutoff"],
                        run_evidence,
                        row["status"],
                        _json(reasons),
                    ),
                )

        funds = bundle["funds"]
        master = (
            funds.drop_duplicates("fund_code").set_index("fund_code").master_code.to_dict()
            if not funds.empty
            else {}
        )
        scope_version = manifest.get("scope_version", "configured")
        share_history_count = 0
        if not funds.empty:
            evidence_id = evidence_ids["funds"]
            for row in funds.to_dict("records"):
                if _missing(row.get("fund_code")) or _missing(row.get("found_date")):
                    continue
                product_id = master.get(row["fund_code"], row["fund_code"])
                cursor.execute(
                    """INSERT INTO fundpos.product_share_history
                    (scope_version,product_id,share_code,representative,share_class,
                     valid_from,valid_to,available_at,evidence_id,quality_status)
                    VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                    (
                        scope_version,
                        product_id,
                        row["fund_code"],
                        row["fund_code"] == product_id,
                        _db_value(row.get("share_class")),
                        row["found_date"],
                        _db_value(row.get("liquidation_date")),
                        manifest["information_cutoff"],
                        evidence_id,
                        (
                            "family_incomplete"
                            if not _missing(row.get("family_metadata_missing"))
                            and bool(row.get("family_metadata_missing"))
                            else "snapshot_observed"
                        ),
                    ),
                )
                share_history_count += 1
        classification_count = 0
        classification = bundle["classification"]
        if not classification.empty:
            evidence_id = evidence_ids["classification"]
            for row in classification.to_dict("records"):
                if any(
                    _missing(row.get(key))
                    for key in ("fund_code", "category", "in_date")
                ):
                    continue
                cursor.execute(
                    """INSERT INTO fundpos.product_classification_history
                    (scope_version,product_id,share_code,category,valid_from,valid_to,
                     available_at,evidence_id,quality_status)
                    VALUES(%s,%s,%s,%s,%s,%s,%s,%s,'snapshot_observed')
                    ON CONFLICT DO NOTHING""",
                    (
                        scope_version,
                        master.get(row["fund_code"], row["fund_code"]),
                        row["fund_code"],
                        row["category"],
                        row["in_date"],
                        _db_value(row.get("out_date")),
                        manifest["information_cutoff"],
                        evidence_id,
                    ),
                )
                classification_count += 1
        asset_reports = bundle["asset_reports"]
        disclosure_count = 0
        if not asset_reports.empty:
            evidence_id = evidence_ids["asset_reports"]
            for row in asset_reports.to_dict("records"):
                if _missing(row.get("fund_code")) or _missing(row.get("report_date")):
                    continue
                report_id = "control:" + hashlib.sha256(
                    f"{evidence_id}|{row['fund_code']}|{row['report_date']}".encode()
                ).hexdigest()
                complete_control = not _missing(row.get("bond_allocation_complete")) and bool(
                    row.get("bond_allocation_complete")
                )
                completeness = "reconciled_asset_control" if complete_control else "partial_or_unverified"
                aum = _db_value(row.get("aum"))
                ordinary_weight = _db_value(row.get("ordinary_bond_weight"))
                cbond_weight = _db_value(row.get("convertible_bond_weight"))
                cursor.execute(
                    """INSERT INTO fundpos.disclosure_report
                    (report_id,product_id,representative_share,report_date,report_type,
                     announcement_date,first_observed_at,evidence_id,stock_value,
                     ordinary_bond_value,convertible_bond_value,net_asset_value,
                     total_asset_value,completeness_status,control_difference,metadata)
                    VALUES(%s,%s,%s,%s,'asset_control',%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
                    ON CONFLICT DO NOTHING""",
                    (
                        report_id,
                        master.get(row["fund_code"], row["fund_code"]),
                        row["fund_code"],
                        row["report_date"],
                        _db_value(row.get("ann_date")),
                        manifest.get("provenance", {}).get("loaded_at"),
                        evidence_id,
                        _db_value(row.get("stock_market_value")),
                        None if aum is None or ordinary_weight is None else aum * ordinary_weight,
                        None if aum is None or cbond_weight is None else aum * cbond_weight,
                        aum,
                        _db_value(row.get("total_asset_value")),
                        completeness,
                        _db_value(row.get("bond_allocation_gap")),
                        _json(
                            {
                                "stock_weight": row.get("stock_weight"),
                                "bond_weight": row.get("bond_weight"),
                                "ordinary_bond_weight": row.get("ordinary_bond_weight"),
                                "convertible_bond_weight": row.get("convertible_bond_weight"),
                                "announcement_source": row.get("announcement_source"),
                            }
                        ),
                    ),
                )
                disclosure_count += 1

        constraints = bundle["constraints"]
        contract_count = 0
        if not constraints.empty:
            evidence_id = evidence_ids["constraints"]
            fields = {
                "stock": ("stock_lower", "stock_upper"),
                "convertible_bond": ("cbond_lower", "cbond_upper"),
                "financing": ("financing_lower", "financing_upper"),
                "gross_assets": (None, "gross_assets_upper"),
                "hk_share_of_equity": (None, "hk_upper_equity"),
            }
            for row in constraints.to_dict("records"):
                if any(
                    _missing(row.get(key))
                    for key in ("fund_code", "ann_date", "effective_date")
                ):
                    continue
                for name, (lower_field, upper_field) in fields.items():
                    lower = _db_value(row.get(lower_field)) if lower_field else None
                    upper = _db_value(row.get(upper_field)) if upper_field else None
                    if lower is None and upper is None:
                        continue
                    denominator = {
                        "stock": row.get("stock_denominator") or "unconfirmed",
                        "convertible_bond": "fund_nav",
                        "financing": "fund_nav",
                        "gross_assets": "fund_nav",
                        "hk_share_of_equity": "equity_weight",
                    }[name]
                    cursor.execute(
                        """INSERT INTO fundpos.contract_constraint
                        (product_id,constraint_name,effective_date,announcement_date,
                         lower_bound,upper_bound,denominator,evidence_id,verified,original_text)
                        VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                        (
                            master.get(row["fund_code"], row["fund_code"]),
                            name,
                            row["effective_date"],
                            row["ann_date"],
                            lower,
                            upper,
                            denominator,
                            evidence_id,
                            bool(row.get("verified", False)),
                            _db_value(row.get("original_text")),
                        ),
                    )
                    contract_count += 1

        canonical = []
        for table, asset_type in (
            ("holdings", "equity"),
            ("bond_holdings", "ordinary_bond"),
            ("cbond_holdings", "convertible_bond"),
        ):
            frame = bundle[table]
            if frame.empty or not {"fund_code", "report_date", "security_code"}.issubset(frame):
                continue
            frame = frame.copy()
            frame["asset_type"] = asset_type
            if table == "bond_holdings":
                convertible = pd.Series(False, index=frame.index)
                for field in ("bond_type", "security_name"):
                    if field in frame:
                        convertible |= frame[field].astype(str).str.contains("可转|可交换", na=False)
                if "is_convertible_period" in frame:
                    convertible |= frame.is_convertible_period.eq(True)
                frame.loc[convertible, "asset_type"] = "convertible_bond"
            frame["source_table"] = table
            canonical.append(frame)
        holding_count = 0
        if canonical:
            holdings = pd.concat(canonical, ignore_index=True, sort=False)
            holdings = holdings.loc[
                holdings.security_code.notna() & holdings.market_value.notna()
            ].copy()
            # Prefer the general bond disclosure when the convertible-only table
            # contains the same security.  This prevents double counting.
            priority = holdings.source_table.map(
                {"holdings": 0, "bond_holdings": 0, "cbond_holdings": 1}
            )
            holdings = (
                holdings.assign(_priority=priority)
                .sort_values("_priority")
                .drop_duplicates(
                    ["fund_code", "report_date", "security_code", "asset_type"],
                    keep="first",
                )
            )
            digest = frame_hash(
                holdings[
                    ["fund_code", "report_date", "security_code", "asset_type", "market_value"]
                ]
            )
            evidence_id = f"normalized_holdings:{digest}"
            self._upsert_evidence_snapshot(
                cursor,
                evidence_id=evidence_id,
                evidence_type="standardized_disclosure_holdings",
                source_name="fundpos",
                source_uri=None,
                content_sha256=digest,
                first_observed_at=manifest.get("provenance", {}).get("loaded_at"),
                normalization_version="v3",
                local_path=str(snapshot.resolve()),
                metadata={"dedup_rule": "bond_detail_precedes_cbond_duplicate"},
            )
            cursor.execute(
                """INSERT INTO fundpos.run_evidence(run_id,evidence_id,evidence_role)
                VALUES(%s,%s,'standardized_disclosure') ON CONFLICT DO NOTHING""",
                (run_id, evidence_id),
            )
            for (fund_code, report_date), report_rows in holdings.groupby(
                ["fund_code", "report_date"], dropna=False
            ):
                report_id = "holding:" + hashlib.sha256(
                    f"{evidence_id}|{fund_code}|{report_date}".encode()
                ).hexdigest()
                announcements = pd.to_datetime(
                    report_rows.get("ann_date", pd.Series(dtype="datetime64[ns]")),
                    errors="coerce",
                ).dropna().unique()
                announcement = pd.Timestamp(announcements[0]) if len(announcements) == 1 else None
                cursor.execute(
                    """INSERT INTO fundpos.disclosure_report
                    (report_id,product_id,representative_share,report_date,report_type,
                     announcement_date,first_observed_at,evidence_id,completeness_status,metadata)
                    VALUES(%s,%s,%s,%s,'standardized_holding',%s,%s,%s,%s,%s::jsonb)
                    ON CONFLICT DO NOTHING""",
                    (
                        report_id,
                        master.get(fund_code, fund_code),
                        fund_code,
                        report_date,
                        announcement,
                        manifest.get("provenance", {}).get("loaded_at"),
                        evidence_id,
                        "announcement_verified" if announcement is not None else "announcement_unverified",
                        _json({"source_tables": sorted(report_rows.source_table.unique())}),
                    ),
                )
                for row in report_rows.to_dict("records"):
                    cursor.execute(
                        """INSERT INTO fundpos.disclosure_holding
                        (report_id,security_code,asset_type,market_value,nav_weight,
                         announcement_date,announcement_source,industry_code,industry_effective_date)
                        VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                        (
                            report_id,
                            row["security_code"],
                            row["asset_type"],
                            _db_value(row["market_value"]),
                            _db_value(row.get("weight")),
                            _db_value(row.get("ann_date")),
                            (
                                row.get("announcement_source")
                                if not _missing(row.get("announcement_source"))
                                else (
                                    "source"
                                    if not _missing(row.get("ann_date"))
                                    else "unverified"
                                )
                            ),
                            None,
                            None,
                        ),
                    )
                    holding_count += 1
        return {
            "snapshot_tables": len(evidence_ids),
            "product_shares": share_history_count,
            "classification_periods": classification_count,
            "disclosure_reports": disclosure_count,
            "holdings": holding_count,
            "contracts": contract_count,
        }

    @staticmethod
    def _upsert_evidence_snapshot(
        cursor,
        *,
        evidence_id: str,
        evidence_type: str,
        source_name: str,
        source_uri: str | None,
        content_sha256: str,
        first_observed_at,
        normalization_version: str,
        local_path: str | None,
        metadata: dict,
    ) -> None:
        """Keep evidence identity immutable while refreshing its audit location.

        Evidence is deduplicated by deterministic identity and content hash.  A
        repository migration does not change that content, but it does change
        where the frozen artifact is maintained.  Preserve the first observed
        timestamp while allowing a current AlphaHome path and metadata to replace
        stale standalone-project locations.
        """

        cursor.execute(
            """INSERT INTO fundpos.evidence_snapshot AS current
            (evidence_id,evidence_type,source_name,source_uri,content_sha256,
             first_observed_at,normalization_version,local_path,metadata)
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)
            ON CONFLICT (evidence_id) DO UPDATE SET
                source_name=EXCLUDED.source_name,
                source_uri=COALESCE(EXCLUDED.source_uri,current.source_uri),
                first_observed_at=COALESCE(current.first_observed_at,EXCLUDED.first_observed_at),
                normalization_version=EXCLUDED.normalization_version,
                local_path=COALESCE(EXCLUDED.local_path,current.local_path),
                metadata=current.metadata || EXCLUDED.metadata""",
            (
                evidence_id,
                evidence_type,
                source_name,
                source_uri,
                content_sha256,
                first_observed_at,
                normalization_version,
                local_path,
                _json(metadata),
            ),
        )

    def _upsert_run_manifest_evidence(
        self, cursor, *, run_id: str, requested_run_id: str, run: Path, data, manifest
    ) -> str:
        evidence_id = "run:" + data["manifest_sha256"]
        self._upsert_evidence_snapshot(
            cursor,
            evidence_id=evidence_id,
            evidence_type="run_manifest",
            source_name="fundpos",
            source_uri=str(run.resolve()),
            content_sha256=data["manifest_sha256"],
            first_observed_at=None,
            normalization_version="v3",
            local_path=str(run.resolve()),
            metadata={
                "input_hash": manifest["input_hash"],
                "run_id": run_id,
                "requested_run_id": requested_run_id,
            },
        )
        cursor.execute(
            """INSERT INTO fundpos.run_evidence(run_id,evidence_id,evidence_role)
            VALUES(%s,%s,'run_manifest') ON CONFLICT DO NOTHING""",
            (run_id, evidence_id),
        )
        return evidence_id

    @staticmethod
    def _insert_scenario_exposures(cursor, run_id: str, records: list[dict]) -> None:
        if not records:
            return
        cursor.executemany(
            """INSERT INTO fundpos.fund_scenario_exposure
            (run_id,valuation_date,product_id,scenario_code,asset_code,
             denominator,exposure,is_primary,diagnostic_only)
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT DO NOTHING""",
            [
                (
                    run_id,
                    row["valuation_date"],
                    row["product_id"],
                    row["scenario_code"],
                    row["asset_code"],
                    row["denominator"],
                    row["exposure"],
                    row["is_primary"],
                    row["diagnostic_only"],
                )
                for row in records
            ],
        )

    def _resolve_run(self, cursor, data, *, registered_only=False):
        """Resolve verified aliases while still accepting equivalent legacy-key rows."""
        requested_id = data["requested_run_id"]
        cursor.execute(
            """WITH requested AS (
                   SELECT re.run_id,bool_or(s.content_sha256=%s) AS exact
                   FROM fundpos.evidence_snapshot s JOIN fundpos.run_evidence re USING(evidence_id)
                   WHERE s.evidence_type='run_manifest' AND re.evidence_role='run_manifest'
                     AND s.metadata->>'requested_run_id'=%s
                   GROUP BY re.run_id
               )
               SELECT r.run_id,r.logical_run_key,r.manifest,m.protocol_sha256,
                      r.manifest_sha256=%s OR coalesce(e.exact,false) AS exact_manifest,
                      e.run_id IS NOT NULL AS registered_request
               FROM fundpos.estimation_run r
               JOIN fundpos.model_registry m USING(model_version)
               LEFT JOIN requested e ON e.run_id=r.run_id
               WHERE r.run_id=%s OR e.run_id IS NOT NULL
                   OR (NOT %s AND r.logical_run_key IN (%s,%s))
               ORDER BY r.run_id""",
            (data["manifest_sha256"], requested_id, data["manifest_sha256"], requested_id,
             registered_only, data["logical_run_key"], data["legacy_run_key"]),
        )
        candidates = cursor.fetchall()
        matched = []
        for actual_id, logical_key, stored_manifest, protocol, exact, registered in candidates:
            explicit = registered or actual_id == requested_id
            if explicit and not exact:
                raise ProtocolError("Requested run ID is already bound to a different manifest")
            products = _fetch_frame(
                cursor,
                """SELECT product_id AS master_code, representative_share AS fund_code, category
                   FROM fundpos.fund_estimate WHERE run_id=%s""",
                (actual_id,),
            )
            try:
                scope = _product_scope(products)
            except DataUnavailable:
                scope = None
            expected = (
                _run_identity(data["manifest"], data["product_scope_sha256"], protocol)
                if registered_only else data["logical_run_key"]
            )
            equivalent = scope is not None and _run_identity(stored_manifest, scope, protocol) == expected
            if equivalent:
                matched.append((actual_id, logical_key))
            elif explicit or logical_key == data["logical_run_key"]:
                raise ProtocolError("Stored run identity or product scope differs from the request")
        if len(matched) > 1:
            raise ProtocolError("More than one stored run matches this identity")
        return matched[0] if matched else None

    def _verify_database_results(self, cursor, data, run_id):
        checks = self._reconcile_rows(cursor, data, run_id)
        if any(
            check[key] for check in checks.values()
            for key in ("missing_rows", "extra_rows", "value_mismatches")
        ):
            failed = [name for name, check in checks.items() if any(
                check[key] for key in ("missing_rows", "extra_rows", "value_mismatches")
            )]
            raise ProtocolError("Stored estimate results differ: " + ", ".join(failed))
        return checks

    def ingest_run(self, run: Path, *, commit=False):
        data = self.preflight_run(run)
        if not commit:
            hidden = {"manifest", "estimates", "aggregates", "scenarios", "assets"}
            return {k: v for k, v in data.items() if k not in hidden} | {
                "status": "dry_run_passed"
            }
        m, estimates, aggregates, scenarios, assets = (
            data["manifest"],
            data["estimates"],
            data["aggregates"],
            data["scenarios"],
            data["assets"],
        )
        run_id = m["run_id"]
        family = m.get("model_family", "equity")
        model_version = f"{family}:{m['configuration']['model']['name']}:{m['code_hash'][:16]}"
        protocol_hash = data["protocol_sha256"]
        owner_exception = _owner_exception(m.get("acceptance_override"))
        formal_publication_eligible = bool(
            m.get("formal_publication", False)
            and m.get("acceptance_id")
            and (m.get("final_holdout_opened", False) or owner_exception is not None)
        )
        exposure_rows = []
        for row in estimates.to_dict("records"):
            for asset in assets:
                value = row.get(asset)
                quality = _exposure_quality(row, asset)
                exposure_rows.append((run_id, row["valuation_date"], row["master_code"], asset, "fund_nav",
                    None if _missing(value) else float(value), "unavailable" if _missing(value) else (quality or row["status"]),
                    bool((quality == "diagnostic") or row["status"] == "degraded")))
        scenario_exposures = _scenario_exposure_records(
            scenarios, estimates, require_complete=family in FIXED_INCOME_FAMILIES
        )
        group_assets = [a for a in assets if a in aggregates]
        lock = int(self.settings.values.get("database", {}).get("lock_key", 66757110))
        evidence_stats = {}
        with self.connect() as connection:
            try:
                with connection.transaction(), connection.cursor() as cursor:
                    cursor.execute("SELECT pg_advisory_xact_lock(%s)", (lock,))
                    existing = self._resolve_run(cursor, data)
                    if existing:
                        existing_run_id, stored_key = existing
                        checks = self._verify_database_results(cursor, data, existing_run_id)
                        evidence_id = self._upsert_run_manifest_evidence(
                            cursor,
                            run_id=existing_run_id,
                            requested_run_id=run_id,
                            run=run,
                            data=data,
                            manifest=m,
                        )
                        evidence_stats = self._ingest_snapshot_evidence(
                            cursor, existing_run_id, m, estimates, evidence_id
                        )
                        cursor.execute(
                            """INSERT INTO fundpos.estimation_attempt
                            (logical_run_key,run_id,status,detail)
                            VALUES(%s,%s,'reused',%s::jsonb)""",
                            (
                                stored_key,
                                existing_run_id,
                                _json({"requested_run_id": run_id,
                                       "product_scope_sha256": data["product_scope_sha256"]}),
                            ),
                        )
                        return {
                            "status": "reused",
                            "run_id": existing_run_id,
                            "requested_run_id": run_id,
                            "logical_run_key": stored_key,
                            "product_scope_sha256": data["product_scope_sha256"],
                            "estimate_rows": checks["fund_estimate"]["actual_rows"],
                            "exposure_rows": checks["fund_exposure"]["actual_rows"],
                            "aggregate_rows": checks["group_estimate"]["actual_rows"],
                            "scenario_exposure_rows": checks["fund_scenario_exposure"]["actual_rows"],
                            **evidence_stats,
                        }
                    cursor.execute("INSERT INTO fundpos.estimation_attempt(logical_run_key,run_id,status) VALUES(%s,%s,'started')",
                                   (data["logical_run_key"], run_id))
                    cursor.execute("""INSERT INTO fundpos.model_registry(model_version,model_family,code_sha256,protocol_sha256,parameters,status,final_holdout_opened)
                        VALUES(%s,%s,%s,%s,%s::jsonb,'research',false) ON CONFLICT(model_version) DO NOTHING""",
                        (model_version, family, m["code_hash"], protocol_hash, _json(m["configuration"]["model"])))
                    cursor.execute(
                        "SELECT protocol_sha256 FROM fundpos.model_registry WHERE model_version=%s",
                        (model_version,),
                    )
                    if cursor.fetchone()[0] != protocol_hash:
                        raise ProtocolError("Model registry uses a different validation protocol")
                    cursor.execute("""INSERT INTO fundpos.estimation_run(run_id,logical_run_key,model_version,model_family,scope_version,
                        valuation_date,information_cutoff,input_sha256,config_sha256,code_sha256,manifest_sha256,source_data_through,status,
                        formal_publication_eligible,final_holdout_opened,manifest,created_at)
                        VALUES(
                            %s,%s,%s,%s,%s,
                            %s,%s,%s,%s,%s,
                            %s,%s,%s,%s,
                            false,%s::jsonb,%s
                        )""",
                        (run_id, data["logical_run_key"], model_version, family, m.get("scope_version", "configured"),
                         m["valuation_date"], m["information_cutoff"], m["input_hash"], m["config_hash"], m["code_hash"],
                         data["manifest_sha256"], m.get("provenance", {}).get("end"), "ingested",
                         formal_publication_eligible, _json(m), m["created_at"]))
                    cursor.execute("CREATE TEMP TABLE stage_fund_estimate (LIKE fundpos.fund_estimate INCLUDING DEFAULTS) ON COMMIT DROP")
                    fund_rows = []
                    diagnostic_fields = {"fund_code", "master_code", "fund_name", "category", "valuation_date", "status", "reason"}
                    for row in estimates.to_dict("records"):
                        diagnostics = {
                            k: v
                            for k, v in row.items()
                            if k not in diagnostic_fields and k not in assets and not _missing(v)
                        }
                        fund_rows.append((run_id, row["valuation_date"], row["master_code"], row["fund_code"], row["category"],
                            row["status"], _db_value(row.get("reason")), _db_value(row.get("aum")),
                            _db_value(row.get("aum_date")), _db_value(row.get("stock_weight")),
                            _db_value(row.get("convertible_bond")), _db_value(row.get("ordinary_bond")),
                            _db_value(row.get("financing")), _db_value(row.get("stock_quality")),
                            _db_value(row.get("cbond_quality")), _db_value(row.get("ordinary_bond_quality")),
                            _db_value(row.get("proxy_ratio")), _db_value(row.get("holdings_report_date")),
                            _db_value(row.get("constraint_error")), _db_value(row.get("return_mae")),
                            _db_value(row.get("r2")), _db_value(row.get("condition_number")),
                            _json(diagnostics)))
                    cursor.executemany("""INSERT INTO stage_fund_estimate VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)""", fund_rows)
                    cursor.execute("INSERT INTO fundpos.fund_estimate SELECT * FROM stage_fund_estimate ON CONFLICT DO NOTHING")
                    cursor.executemany("""INSERT INTO fundpos.fund_exposure(run_id,valuation_date,product_id,asset_code,denominator,exposure,value_status,diagnostic_only)
                        VALUES(%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""", exposure_rows)
                    self._insert_scenario_exposures(
                        cursor, run_id, scenario_exposures
                    )
                    for row in aggregates.to_dict("records"):
                        key = f"{row['valuation_date']}:{row['category']}"
                        cursor.execute("""INSERT INTO fundpos.group_estimate VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                            ON CONFLICT DO NOTHING""", (run_id, key, row["category"], row["weighting"], row["status"],
                            row["universe_count"], row["valid_count"], row["count_coverage"],
                            _db_value(row.get("aum_coverage")), row["aum_known_count"],
                            _db_value(row.get("known_aum"))))
                        for asset in group_assets:
                            value = row.get(asset)
                            asset_status = row.get(f"{asset}_status", row["status"])
                            cursor.execute(
                                """INSERT INTO fundpos.group_exposure
                                (run_id,group_key,weighting,asset_code,denominator,
                                 exposure,value_status,universe_count,valid_count,
                                 count_coverage,aum_coverage,diagnostic_only)
                                VALUES(%s,%s,%s,%s,'fund_nav',%s,%s,%s,%s,%s,%s,%s)
                                ON CONFLICT DO NOTHING""",
                                (
                                    run_id,
                                    key,
                                    row["weighting"],
                                    asset,
                                    None if _missing(value) else float(value),
                                    "unavailable" if _missing(value) else asset_status,
                                    row["universe_count"],
                                    row.get(f"{asset}_valid_count", row["valid_count"]),
                                    row.get(f"{asset}_count_coverage", row["count_coverage"]),
                                    _db_value(row.get(f"{asset}_aum_coverage", row.get("aum_coverage"))),
                                    asset_status != "complete",
                                ),
                            )
                    self._verify_database_results(cursor, data, run_id)
                    evidence_id = self._upsert_run_manifest_evidence(
                        cursor,
                        run_id=run_id,
                        requested_run_id=run_id,
                        run=run,
                        data=data,
                        manifest=m,
                    )
                    evidence_stats = self._ingest_snapshot_evidence(
                        cursor, run_id, m, estimates, evidence_id
                    )
                    cursor.execute("UPDATE fundpos.estimation_attempt SET status='committed' WHERE logical_run_key=%s AND run_id=%s AND status='started'",
                                   (data["logical_run_key"], run_id))
            except Exception as exc:
                connection.rollback()
                try:
                    with connection.cursor() as cursor:
                        cursor.execute(
                            """INSERT INTO fundpos.estimation_attempt
                            (logical_run_key,run_id,status,detail)
                            VALUES(%s,%s,'failed',%s::jsonb)""",
                            (
                                data["logical_run_key"],
                                run_id,
                                _json({"error_type": type(exc).__name__}),
                            ),
                        )
                    connection.commit()
                except psycopg.Error:
                    connection.rollback()
                raise
        return {"status": "committed", "run_id": run_id, "requested_run_id": run_id,
                "logical_run_key": data["logical_run_key"], "product_scope_sha256": data["product_scope_sha256"],
                "estimate_rows": len(estimates), "exposure_rows": len(exposure_rows),
                "aggregate_rows": len(aggregates), "scenario_exposure_rows": len(scenario_exposures),
                **evidence_stats}

    def preflight_validation(self, path: Path):
        content = json.loads(path.read_text(encoding="utf8"))
        accepted = {"complete", "passed", "conditional_complete"}
        if content.get("status") not in accepted:
            raise ProtocolError("Only completed or conditional-complete validation can be registered")
        required = {
            "model_family",
            "model_version",
            "phase",
            "scope_version",
            "truth_version",
            "protocol_hash",
            "metrics",
        }
        if not required.issubset(content):
            raise DataUnavailable("VALIDATION_SCHEMA", ", ".join(sorted(required - content.keys())))
        owner_exception = _owner_exception(content.get("acceptance_override"))
        if owner_exception is not None and not (
            content["status"] == "passed" and content["phase"] == "approval"
        ):
            raise ProtocolError(
                "Project-owner acceptance override requires status=passed and phase=approval"
            )
        validation_id = content.get("validation_id") or file_hash(path)
        evidence_hash = file_hash(path)
        return {
            "content": content,
            "validation_id": validation_id,
            "evidence_sha256": evidence_hash,
            "model_version": content["model_version"],
            "status": content["status"],
            "phase": content["phase"],
            "formal_publication_eligible": bool(
                (
                    content["status"] in {"complete", "passed"}
                    and content["phase"] == "final"
                    and content.get("final_holdout_opened", False)
                    and content.get("eligible_for_formal_promotion", True)
                )
                or owner_exception is not None
            ),
        }

    def ingest_validation(self, path: Path, *, commit=True):
        checked = self.preflight_validation(path)
        content = checked["content"]
        if not commit:
            return {key: value for key, value in checked.items() if key != "content"} | {
                "status": "dry_run"
            }
        code_hash = content.get("recalculation_code_hash") or content.get("code_hash")
        if not code_hash:
            raise DataUnavailable("VALIDATION_SCHEMA", "recalculation_code_hash")
        parameters = {
            "selected_candidate": content.get("selected_candidate"),
            "evidence_scope": content.get("evidence_scope"),
            "smoothing_validation_cadence": content.get("smoothing_validation_cadence"),
        }
        metrics_payload = {
            "models": content["metrics"],
            "individual_coverage_metrics": content.get("individual_coverage_metrics"),
            "diagnostic_group_metrics": content.get("diagnostic_group_metrics"),
            "all_asset_label_count": content.get("all_asset_label_count"),
            "all_industry_label_count": content.get("all_industry_label_count"),
            "common_label_count": content.get("common_label_count"),
            "common_industry_label_count": content.get("common_industry_label_count"),
            "evidence_warnings": content.get("evidence_warnings", []),
            "selection_assessment": content.get("selection_assessment"),
            "input_hash": content.get("input_hash"),
            "source_input_hash": content.get("source_input_hash"),
            "acceptance_override": content.get("acceptance_override"),
            "source_validation": content.get("source_validation"),
        }
        result_status = "committed"
        with self.connect() as connection, connection.transaction(), connection.cursor() as cursor:
            cursor.execute(
                "SELECT pg_advisory_xact_lock(%s)",
                (int(self.settings.values.get("database", {}).get("lock_key", 66757110)) + 1,),
            )
            cursor.execute(
                """INSERT INTO fundpos.model_registry
                (model_version,model_family,code_sha256,protocol_sha256,parameters,status,final_holdout_opened)
                VALUES(%s,%s,%s,%s,%s::jsonb,%s,%s)
                ON CONFLICT(model_version) DO NOTHING""",
                (
                    content["model_version"],
                    content["model_family"],
                    code_hash,
                    content["protocol_hash"],
                    _json(parameters),
                    "conditional_research"
                    if content["status"] == "conditional_complete"
                    else "validated",
                    bool(content.get("final_holdout_opened", False)),
                ),
            )
            cursor.execute(
                """SELECT model_family,code_sha256,protocol_sha256
                FROM fundpos.model_registry WHERE model_version=%s""",
                (content["model_version"],),
            )
            registered = cursor.fetchone()
            if registered != (
                content["model_family"],
                code_hash,
                content["protocol_hash"],
            ):
                raise ProtocolError("Existing model version has different code or protocol")
            if content.get("acceptance_override") is not None:
                cursor.execute(
                    """UPDATE fundpos.model_registry
                    SET status='approved_with_exception'
                    WHERE model_version=%s""",
                    (content["model_version"],),
                )
            cursor.execute(
                "SELECT evidence_sha256 FROM fundpos.validation_result WHERE validation_id=%s",
                (checked["validation_id"],),
            )
            existing = cursor.fetchone()
            if existing:
                if existing[0] != checked["evidence_sha256"]:
                    raise ProtocolError("Existing validation id has different evidence")
                result_status = "reused"
            else:
                cursor.execute(
                    """INSERT INTO fundpos.validation_result
                    VALUES(%s,%s,%s,%s,%s,%s,%s::jsonb,%s,%s,now())""",
                    (
                        checked["validation_id"],
                        content["model_version"],
                        content["phase"],
                        content["scope_version"],
                        content["truth_version"],
                        content["status"],
                        _json(metrics_payload),
                        bool(content.get("final_holdout_opened", False)),
                        checked["evidence_sha256"],
                    ),
                )
        return {key: value for key, value in checked.items() if key != "content"} | {
            "status": result_status
        }

    @staticmethod
    def _lock_publication(cursor, publication_key):
        # The first publication has no row available for a row lock. Hold the
        # same per-key transaction lock for publishing and revocation.
        cursor.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        cursor.execute(
            "SELECT pg_advisory_xact_lock(hashtext('fundpos.publication'), hashtext(%s))",
            (publication_key,),
        )

    @staticmethod
    def _check_publication_scope(cursor, publication_key, run_id):
        # Revocation removes the active pointer, not the identity of the key.
        cursor.execute(
            """SELECT EXISTS (
                 SELECT 1 FROM fundpos.publication p
                 JOIN fundpos.estimation_run h USING (run_id)
                 JOIN fundpos.estimation_run c ON c.run_id=%s
                 WHERE p.publication_key=%s AND
                   (h.model_family,h.scope_version) IS DISTINCT FROM (c.model_family,c.scope_version)
               )""",
            (run_id, publication_key),
        )
        if cursor.fetchone()[0]:
            raise ProtocolError("Publication key belongs to a different model family or scope")

    @staticmethod
    def _check_stored_scenarios(cursor, run_id):
        cursor.execute(
            """WITH estimates AS (
                  SELECT product_id, valuation_date, jsonb_object_agg(asset_code, exposure) AS assets
                  FROM fundpos.fund_exposure WHERE run_id=%s AND denominator='fund_nav'
                  GROUP BY product_id, valuation_date
               ), scenarios AS (
                  SELECT product_id,valuation_date,scenario_code,
                         bool_and(denominator='fund_nav' AND diagnostic_only
                                  AND exposure::text NOT IN ('NaN','Infinity','-Infinity')) AS valid,
                         bool_or(is_primary) AS any_primary, bool_and(is_primary) AS all_primary,
                         jsonb_object_agg(asset_code,exposure) AS assets
                  FROM fundpos.fund_scenario_exposure WHERE run_id=%s
                  GROUP BY product_id,valuation_date,scenario_code
               )
               SELECT f.product_id,f.status,f.valuation_date=r.valuation_date,
                      f.diagnostics, f.stock_weight,e.assets,s.scenario_code,s.valid,
                      s.any_primary,s.all_primary,s.assets,count(*) OVER (PARTITION BY f.product_id)
               FROM fundpos.fund_estimate f JOIN fundpos.estimation_run r USING (run_id)
               JOIN scenarios s ON (s.product_id,s.valuation_date)=(f.product_id,f.valuation_date)
               LEFT JOIN estimates e ON (e.product_id,e.valuation_date)=(f.product_id,f.valuation_date)
               WHERE f.run_id=%s""",
            (run_id, run_id, run_id),
        )
        for (product, status, dated, diag, stock, funds, code, valid,
             any_primary, all_primary, values, count) in cursor:
            primary = _normalize_primary_scenario((diag or {}).get("primary_scenario"))
            if (not valid or not dated or status not in COVERED_ESTIMATE_STATUSES
                    or not code.strip() or not primary or not funds
                    or any_primary != all_primary or all_primary != (code == primary)):
                raise DataUnavailable("RUN_SCHEMA", f"Invalid primary scenario evidence for {product}")
            _validate_scenario(values, {**diag, **funds, "stock_weight": stock},
                               primary=all_primary, code=code, count=count)

    @staticmethod
    def _evaluate_publication_candidate(
        cursor, run_id: str, validation_id: str
    ) -> dict:
        cursor.execute(
            """SELECT r.formal_publication_eligible,v.status,v.phase,v.final_holdout_opened,
                EXISTS(SELECT 1 FROM fundpos.group_estimate g WHERE g.run_id=r.run_id)
                AND NOT EXISTS(SELECT 1 FROM fundpos.group_estimate g WHERE g.run_id=r.run_id AND g.status<>'complete'),
                v.metrics->'acceptance_override',
                r.model_family, NOT EXISTS (
                    SELECT 1 FROM fundpos.group_estimate g WHERE g.run_id=r.run_id
                    AND g.group_key IS DISTINCT FROM to_char(r.valuation_date,'YYYY-MM-DD') || ':' || g.category
                )
                FROM fundpos.estimation_run r JOIN fundpos.validation_result v ON v.model_version=r.model_version
                WHERE r.run_id=%s AND v.validation_id=%s AND v.scope_version=r.scope_version""",
            (run_id, validation_id),
        )
        row = cursor.fetchone()
        if not row:
            return {
                "eligible": False,
                "approval_mode": None,
                "reason": (
                    "Publication requires final validation and complete count/AUM gates "
                    "or an explicit project-owner exception"
                ),
            }
        try:
            owner_exception = _owner_exception(row[5]) if row[5] else None
        except ProtocolError as exc:
            return {"eligible": False, "approval_mode": None, "reason": str(exc)}
        standard_approval = bool(
            row[0]
            and row[1] in {"complete", "passed"}
            and row[2] == "final"
            and row[3]
            and row[4]
        )
        exception_approval = bool(
            row[0]
            and row[1] == "passed"
            and row[2] == "approval"
            and owner_exception is not None
            and (row[4] or owner_exception["allow_partial_groups"])
        )
        if not (standard_approval or exception_approval):
            return {
                "eligible": False,
                "approval_mode": None,
                "reason": (
                    "Publication requires final validation and complete count/AUM gates "
                    "or an explicit project-owner exception"
                ),
            }
        if not row[7]:
            return {"eligible": False, "approval_mode": None, "reason": "Invalid aggregate date or category"}
        model_family = row[6]
        approval_mode = "project_owner_exception" if exception_approval else "standard"
        if model_family in FIXED_INCOME_FAMILIES:
            cursor.execute(
                """WITH covered AS (
                    SELECT DISTINCT product_id FROM fundpos.fund_estimate
                    WHERE run_id=%s AND status IN ('ok', 'degraded')
                ), scen AS (
                    SELECT product_id, bool_or(is_primary) AS has_primary
                    FROM fundpos.fund_scenario_exposure
                    WHERE run_id=%s
                    GROUP BY product_id
                )
                SELECT
                    (SELECT count(*) FROM fundpos.fund_scenario_exposure WHERE run_id=%s),
                    (SELECT count(*) FROM covered c LEFT JOIN scen s USING(product_id) WHERE s.product_id IS NULL),
                    (SELECT count(*) FROM covered c LEFT JOIN scen s USING(product_id) WHERE NOT coalesce(s.has_primary, false))""",
                (run_id, run_id, run_id),
            )
            scenario_count, missing_covered, missing_primary = cursor.fetchone()
            if not scenario_count:
                return {
                    "eligible": False,
                    "approval_mode": None,
                    "reason": "Fixed-income formal publication requires non-empty scenario exposures",
                }
            if missing_covered:
                return {
                    "eligible": False,
                    "approval_mode": None,
                    "reason": "Fixed-income formal publication is missing scenario exposures for covered products",
                }
            if missing_primary:
                return {
                    "eligible": False,
                    "approval_mode": None,
                    "reason": "Fixed-income formal publication is missing primary scenario exposures",
                }
            try:
                FundposDatabase._check_stored_scenarios(cursor, run_id)
            except DataUnavailable as exc:
                return {"eligible": False, "approval_mode": None, "reason": str(exc)}
        return {"eligible": True, "approval_mode": approval_mode, "reason": None}

    def publish(self, run_id: str, validation_id: str, publication_key: str):
        with self.connect() as connection, connection.transaction(), connection.cursor() as cursor:
            self._lock_publication(cursor, publication_key)
            self._check_publication_scope(cursor, publication_key, run_id)
            check = self._evaluate_publication_candidate(cursor, run_id, validation_id)
            if not check["eligible"]:
                raise ProtocolError(check["reason"])
            approval_mode = check["approval_mode"]
            cursor.execute(
                """SELECT validation_id,is_current,revoked_at FROM fundpos.publication
                   WHERE publication_key=%s AND run_id=%s""",
                (publication_key, run_id),
            )
            existing = cursor.fetchone()
            if existing:
                if existing[0] != validation_id:
                    raise ProtocolError("This run was already published using a different validation")
                if existing[2] is not None:
                    return {
                        "status": "revoked",
                        "publication_key": publication_key,
                        "run_id": run_id,
                        "validation_id": validation_id,
                        "is_current": False,
                        "revoked_at": (
                            existing[2].isoformat()
                            if hasattr(existing[2], "isoformat")
                            else str(existing[2])
                        ),
                        "approval_mode": approval_mode,
                    }
                return {
                    "status": "reused",
                    "publication_key": publication_key,
                    "run_id": run_id,
                    "validation_id": validation_id,
                    "is_current": bool(existing[1]),
                    "approval_mode": approval_mode,
                }

            cursor.execute(
                """SELECT p.run_id, candidate.model_family=active.model_family
                       AND candidate.scope_version=active.scope_version,
                       (candidate.valuation_date,candidate.information_cutoff,candidate.created_at,candidate.run_id)
                       < (active.valuation_date,active.information_cutoff,active.created_at,active.run_id)
                   FROM fundpos.publication p
                   JOIN fundpos.estimation_run active ON active.run_id=p.run_id
                   JOIN fundpos.estimation_run candidate ON candidate.run_id=%s
                   WHERE p.publication_key=%s AND p.is_current""",
                (run_id, publication_key),
            )
            current = cursor.fetchone()
            if current and not current[1]:
                raise ProtocolError("Publication key belongs to a different model family or scope")
            if current and current[2]:
                return {
                    "status": "superseded", "run_id": run_id, "validation_id": validation_id,
                    "publication_key": publication_key, "current_run_id": current[0], "is_current": False,
                }

            cursor.execute(
                "UPDATE fundpos.publication SET is_current=false WHERE publication_key=%s AND is_current",
                (publication_key,),
            )
            cursor.execute(
                """INSERT INTO fundpos.publication
                (publication_key,run_id,validation_id,published_at) VALUES(%s,%s,%s,clock_timestamp())""",
                (publication_key, run_id, validation_id),
            )
            cursor.execute("""INSERT INTO fundpos.publication_event
                (publication_key,run_id,event_type,event_at,detail)
                VALUES(%s,%s,'published',clock_timestamp(),%s::jsonb)""",
                (publication_key, run_id, _json({"approval_mode": approval_mode})))
            return {
                "status": "published",
                "publication_key": publication_key,
                "run_id": run_id,
                "validation_id": validation_id,
                "is_current": True,
                "approval_mode": approval_mode,
            }

    def revoke(self, publication_key: str, reason: str):
        with self.connect() as connection, connection.transaction(), connection.cursor() as cursor:
            self._lock_publication(cursor, publication_key)
            cursor.execute(
                "SELECT run_id FROM fundpos.publication WHERE publication_key=%s AND is_current",
                (publication_key,),
            )
            row = cursor.fetchone()
            if not row:
                raise DataUnavailable("NO_CURRENT_PUBLICATION", publication_key)
            cursor.execute("""UPDATE fundpos.publication SET is_current=false,revoked_at=clock_timestamp()
                WHERE publication_key=%s AND is_current""", (publication_key,))
            cursor.execute("""INSERT INTO fundpos.publication_event(publication_key,run_id,event_type,event_at,detail)
                VALUES(%s,%s,'revoked',clock_timestamp(),%s::jsonb)""",
                (publication_key, row[0], _json({"reason": reason})))
            cursor.execute(
                """SELECT publication_id, run_id, validation_id
                   FROM fundpos.publication
                   WHERE publication_key=%s AND revoked_at IS NULL
                   ORDER BY published_at DESC, publication_id DESC""",
                (publication_key,),
            )
            for cand_pub_id, cand_run_id, cand_validation_id in cursor.fetchall():
                self._check_publication_scope(cursor, publication_key, cand_run_id)
                check = self._evaluate_publication_candidate(
                    cursor, cand_run_id, cand_validation_id
                )
                if check["eligible"]:
                    cursor.execute(
                        "UPDATE fundpos.publication SET is_current=true WHERE publication_id=%s",
                        (cand_pub_id,),
                    )
                    break

    def reconcile(self, run: Path, *, expected_run_id: str | None = None):
        data = self.preflight_run(run)
        with self.connect(read_only=True) as connection, connection.cursor() as cursor:
            cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            resolved = self._resolve_run(cursor, data, registered_only=True)
            if resolved is None:
                raise DataUnavailable("RUN_NOT_REGISTERED", data["requested_run_id"])
            run_id, _ = resolved
            if expected_run_id is not None and run_id != expected_run_id:
                raise ProtocolError("Reconciliation resolved a different stored run ID")
            checks = self._reconcile_rows(cursor, data, run_id)
        passed = all(not check[key] for check in checks.values()
                     for key in ("missing_rows", "extra_rows", "value_mismatches"))
        return {
            "status": "passed" if passed else "failed",
            "run_id": run_id,
            "requested_run_id": data["requested_run_id"],
            "product_scope_sha256": data["product_scope_sha256"],
            "canonical_store": "alphadb.fundpos",
            "comparison_source": "immutable_run_parquet",
            "database_checks": checks,
        }

    def _reconcile_rows(self, cursor, data, run_id):
        database_funds = _fetch_frame(
            cursor,
            """SELECT valuation_date,product_id,representative_share,category,status,
            reason,aum,aum_date,stock_weight,convertible_bond_weight,
            ordinary_bond_weight,financing_weight,stock_quality,
            convertible_bond_quality,ordinary_bond_quality,proxy_ratio,
            holdings_report_date,constraint_error,return_mae,r2,condition_number
            FROM fundpos.fund_estimate WHERE run_id=%s""",
            (run_id,),
        )
        database_exposures = _fetch_frame(
            cursor,
            """SELECT valuation_date,product_id,asset_code,denominator,exposure,
            value_status,diagnostic_only FROM fundpos.fund_exposure WHERE run_id=%s""",
            (run_id,),
        )
        database_groups = _fetch_frame(
            cursor,
            """SELECT group_key,category,weighting,status,universe_count,valid_count,
            count_coverage,aum_coverage,aum_known_count,known_aum
            FROM fundpos.group_estimate WHERE run_id=%s""",
            (run_id,),
        )
        database_group_exposures = _fetch_frame(
            cursor,
            """SELECT group_key,weighting,asset_code,denominator,exposure,value_status,
            universe_count,valid_count,count_coverage,aum_coverage,diagnostic_only
            FROM fundpos.group_exposure WHERE run_id=%s""",
            (run_id,),
        )
        database_scenario_exposures = _fetch_frame(
            cursor,
            """SELECT valuation_date,product_id,scenario_code,asset_code,
            denominator,exposure,is_primary,diagnostic_only
            FROM fundpos.fund_scenario_exposure WHERE run_id=%s""",
            (run_id,),
        )

        estimates, aggregates, scenarios, assets = (
            data["estimates"],
            data["aggregates"],
            data["scenarios"],
            data["assets"],
        )
        fund_mapping = {
            "master_code": "product_id",
            "fund_code": "representative_share",
            "convertible_bond": "convertible_bond_weight",
            "ordinary_bond": "ordinary_bond_weight",
            "financing": "financing_weight",
            "cbond_quality": "convertible_bond_quality",
        }
        expected_funds = estimates.rename(columns=fund_mapping).copy()
        fund_columns = [
            "valuation_date",
            "product_id",
            "representative_share",
            "category",
            "status",
            "reason",
            "aum",
            "aum_date",
            "stock_weight",
            "convertible_bond_weight",
            "ordinary_bond_weight",
            "financing_weight",
            "stock_quality",
            "convertible_bond_quality",
            "ordinary_bond_quality",
            "proxy_ratio",
            "holdings_report_date",
            "constraint_error",
            "return_mae",
            "r2",
            "condition_number",
        ]
        for column in fund_columns:
            if column not in expected_funds:
                expected_funds[column] = None
        fund_check = _compare_frames(
            expected_funds,
            database_funds,
            keys=["valuation_date", "product_id"],
            columns=[column for column in fund_columns if column not in {"valuation_date", "product_id"}],
        )

        exposure_rows = []
        for row in estimates.to_dict("records"):
            for asset in assets:
                value = row.get(asset)
                quality = _exposure_quality(row, asset)
                exposure_rows.append(
                    {
                        "valuation_date": row["valuation_date"],
                        "product_id": row["master_code"],
                        "asset_code": asset,
                        "denominator": "fund_nav",
                        "exposure": None if _missing(value) else float(value),
                        "value_status": (
                            "unavailable" if _missing(value) else (quality or row["status"])
                        ),
                        "diagnostic_only": bool(
                            quality == "diagnostic" or row["status"] == "degraded"
                        ),
                    }
                )
        exposure_check = _compare_frames(
            pd.DataFrame(exposure_rows),
            database_exposures,
            keys=["valuation_date", "product_id", "asset_code", "denominator"],
            columns=["exposure", "value_status", "diagnostic_only"],
        )

        expected_groups = aggregates.copy()
        expected_groups["group_key"] = (
            expected_groups.valuation_date.astype(str).str[:10]
            + ":"
            + expected_groups.category.astype(str)
        )
        group_columns = [
            "category",
            "status",
            "universe_count",
            "valid_count",
            "count_coverage",
            "aum_coverage",
            "aum_known_count",
            "known_aum",
        ]
        group_check = _compare_frames(
            expected_groups,
            database_groups,
            keys=["group_key", "weighting"],
            columns=group_columns,
        )
        group_exposure_rows = []
        for row in aggregates.to_dict("records"):
            group_key = f"{str(row['valuation_date'])[:10]}:{row['category']}"
            for asset in [column for column in assets if column in aggregates]:
                value = row.get(asset)
                group_exposure_rows.append(
                    {
                        "group_key": group_key,
                        "weighting": row["weighting"],
                        "asset_code": asset,
                        "denominator": "fund_nav",
                        "exposure": None if _missing(value) else float(value),
                        "value_status": (
                            "unavailable"
                            if _missing(value)
                            else row.get(f"{asset}_status", row["status"])
                        ),
                        "universe_count": row["universe_count"],
                        "valid_count": row.get(f"{asset}_valid_count", row["valid_count"]),
                        "count_coverage": row.get(
                            f"{asset}_count_coverage", row["count_coverage"]
                        ),
                        "aum_coverage": row.get(
                            f"{asset}_aum_coverage", row.get("aum_coverage")
                        ),
                        "diagnostic_only": row.get(f"{asset}_status", row["status"])
                        != "complete",
                    }
                )
        group_exposure_check = _compare_frames(
            pd.DataFrame(group_exposure_rows),
            database_group_exposures,
            keys=["group_key", "weighting", "asset_code", "denominator"],
            columns=[
                "exposure",
                "value_status",
                "universe_count",
                "valid_count",
                "count_coverage",
                "aum_coverage",
                "diagnostic_only",
            ],
        )
        scenario_exposure_check = _compare_frames(
            pd.DataFrame(
                _scenario_exposure_records(scenarios, estimates),
                columns=[
                    "valuation_date",
                    "product_id",
                    "scenario_code",
                    "asset_code",
                    "denominator",
                    "exposure",
                    "is_primary",
                    "diagnostic_only",
                ],
            ),
            database_scenario_exposures,
            keys=[
                "valuation_date",
                "product_id",
                "scenario_code",
                "asset_code",
                "denominator",
            ],
            columns=["exposure", "is_primary", "diagnostic_only"],
        )

        return {
            "fund_estimate": fund_check,
            "fund_exposure": exposure_check,
            "group_estimate": group_check,
            "group_exposure": group_exposure_check,
            "fund_scenario_exposure": scenario_exposure_check,
        }

    def query_estimates(
        self,
        *,
        product_id: str | None = None,
        run_id: str | None = None,
        observed_at: str | pd.Timestamp | None = None,
        published: bool = False,
    ) -> pd.DataFrame:
        """Read long-form estimates by exact version, publication, or observed time."""
        if sum(value is not None for value in (run_id, observed_at)) + int(published) > 1:
            raise ValueError("Choose only one of run_id, observed_at, or published")
        parameters = []
        filters = []
        if product_id:
            filters.append("product_id=%s")
            parameters.append(product_id)
        if published:
            sql = "SELECT * FROM fundpos.published_current"
        elif run_id:
            sql = """SELECT r.model_family,r.model_version,r.valuation_date,
                r.information_cutoff,r.source_data_through,e.product_id,e.status,e.reason,
                x.asset_code,x.denominator,x.exposure,x.value_status,x.diagnostic_only,r.run_id
                FROM fundpos.estimation_run r
                JOIN fundpos.fund_estimate e ON e.run_id=r.run_id
                JOIN fundpos.fund_exposure x ON x.run_id=e.run_id
                 AND x.valuation_date=e.valuation_date AND x.product_id=e.product_id"""
            filters.append("r.run_id=%s")
            parameters.append(run_id)
            if product_id:
                filters[-2] = "e.product_id=%s"
        elif observed_at is not None:
            sql = """SELECT DISTINCT ON (e.product_id,r.model_family,x.asset_code,x.denominator)
                e.product_id,r.model_family,r.model_version,r.valuation_date,
                r.information_cutoff,r.source_data_through,e.status,e.reason,x.asset_code,
                x.denominator,x.exposure,x.value_status,x.diagnostic_only,r.run_id
                FROM fundpos.estimation_run r
                JOIN fundpos.fund_estimate e ON e.run_id=r.run_id
                JOIN fundpos.fund_exposure x ON x.run_id=e.run_id
                 AND x.valuation_date=e.valuation_date AND x.product_id=e.product_id"""
            filters.append("r.ingested_at<=%s")
            parameters.append(pd.Timestamp(observed_at).to_pydatetime())
            if product_id:
                filters[-2] = "e.product_id=%s"
            order = " ORDER BY e.product_id,r.model_family,x.asset_code,x.denominator,r.ingested_at DESC"
        else:
            sql = "SELECT * FROM fundpos.latest_available"
        if filters:
            sql += " WHERE " + " AND ".join(filters)
        if observed_at is not None and not published and run_id is None:
            sql += order
        with self.connect(read_only=True) as connection, connection.cursor() as cursor:
            return _fetch_frame(cursor, sql, tuple(parameters))
