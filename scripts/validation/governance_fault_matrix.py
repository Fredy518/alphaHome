"""Exercise each configured SQL product's release and rollback paths in a disposable local directory."""

from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import argparse

from alphahome.governance.local import read, save, now, fingerprint
from alphahome.governance.planning import configuration
from alphahome.governance.vault import (
    pack,
    publish,
    load_release,
    unpack,
    restore_pointer,
)


def exercise(root, key, spec, source, digest):
    original = load_release(source, spec["group"], release=digest)
    day = original["period"]
    part = original["products"][key]
    columns = part["columns"]
    keys = part["keys"]
    records = unpack(source, part)
    rows = records[:32]
    if (
        not rows
        or not spec["schema"]
        or not spec["values"]
        or len(records) != spec["rows"]
    ):
        raise ValueError("unverified_input")
    base = pack(root, columns, keys, rows)

    def emit(product, checks):
        return publish(
            root,
            key,
            day,
            {key: product},
            checks,
            run_id="fault_test",
            inputs={key: fingerprint(product)},
            formula="disposable_test",
        )

    def same(expected):
        if load_release(root, key, business_date=day)["version"] != expected["version"]:
            raise ValueError("unexpected_publication")

    proof = {"rows_tested": len(rows), "observed_release": digest, "mode": spec["mode"]}
    a = emit(base, {"complete": True})
    if a["status"] != "published":
        raise ValueError("first_release")
    same(a)
    replay = emit(pack(root, columns, keys, list(reversed(rows))), {"complete": True})
    if replay["status"] != "unchanged" or replay["release"] != a["release"]:
        raise ValueError("retry")
    proof.update(original=True, retry=True)
    try:
        pack(root, columns, keys, rows + rows[:1])
    except ValueError as exc:
        if str(exc) != "null_or_duplicate_key":
            raise
        proof["duplicate_rejected"] = True
    else:
        raise ValueError("duplicate_accepted")
    reduced = pack(root, columns, keys, rows[:-1])
    if (
        emit(reduced, {"complete": reduced["rows"] == base["rows"]})["status"]
        != "blocked"
    ):
        raise ValueError("partial_accepted")
    same(a)
    proof["partial_held"] = True
    new_rows = [list(r) for r in rows]
    # This is a storage protocol test; a synthetic marker cannot enter a business table.
    revision = pack(
        root, columns + ["test_revision"], keys, [r + [1] for r in new_rows]
    )
    with patch(
        "alphahome.governance.vault.save",
        side_effect=InterruptedError("commit_boundary"),
    ):
        try:
            emit(revision, {"complete": True})
        except InterruptedError:
            pass
        else:
            raise ValueError("missing_interruption")
    same(a)
    proof["interrupted_old_readable"] = True
    b = emit(revision, {"complete": True})
    same(b)
    if (
        b["status"] != "published"
        or b["version"] == a["version"]
        or load_release(root, key, release=b["release"])["prior"] != a["release"]
    ):
        raise ValueError("revision_chain")
    proof["revision_link"] = True
    restore_pointer(root, key, expected=b["release"], previous=a["release"])
    same(a)
    if load_release(root, key, release=b["release"])["version"] != b["version"]:
        raise ValueError("revision_lost")
    proof["restored"] = True
    return proof


def run(baseline, codec, output):
    products = read(codec / "comparison.json")["products"]
    if set(products) != set(configuration()[0]["products"]):
        raise ValueError("cohort")
    with TemporaryDirectory(prefix="ah_release_probe_") as tmp:
        root = Path(tmp)
        results = {}
        for key, spec in products.items():
            if spec["mode"] == "baseline":
                source = baseline / "vault"
            elif spec["mode"] == "typed_replay_only_not_accepted":
                source = codec / "isolated-codec"
            else:
                raise ValueError("unknown_origin")
            results[key] = exercise(root, key, spec, source, spec["release"])
        save(output, dict(at=now(), scope="isolated_protocol_only", products=results))
    return len(results)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for name in ["baseline", "codec", "output"]:
        p.add_argument("--" + name, required=True, type=Path)
    print(run(**vars(p.parse_args())))
