"""Read-only operating inventory helpers. No Windows or DB side effects."""

from scripts.validation.operating_inventory import type_status, observation, write
import csv


def test_never_run_is_not_a_failed_attempt():
    from scripts.validation.operating_inventory import terminal_failure
    assert not terminal_failure({"state":"Ready","code":267011})
    assert not terminal_failure({"state":"Running","code":267009})
    assert terminal_failure({"state":"Ready","code":1})
    assert not terminal_failure({"state":"Ready","code":0})


def test_distinguish_aliases_capacity_and_scale():
    assert type_status("TIMESTAMPTZ", "timestamp with time zone") == "same"
    assert type_status("varchar(20)", "character varying(30)") == "wider"
    assert type_status("numeric(20,2)", "numeric(20,4)") == "smaller_integer_capacity"
    assert type_status("decimal(24,6)", "numeric(20,4)") == "smaller_scale"
    assert type_status(None, "double precision") == "db_only"
    assert type_status("numeric", None) == "missing"


def test_observation_reads_lists_and_never_executes(tmp_path):
    path = tmp_path / "external.py"
    path.write_text(
        "raise RuntimeError()\nSETTLE=['x','y']\nFINANCIAL=['y','z']\n", "utf8"
    )
    assert observation(path) == {"x", "y", "z"}
    assert observation(None) == set()


def test_csv_guards_formula_prefix(tmp_path):
    path = tmp_path / "output.csv"
    write(path, [dict(column="=bad", meaning="正常")])
    with path.open(encoding="utf-8-sig") as f:
        assert list(csv.DictReader(f)) == [dict(column="'=bad", meaning="正常")]
