"""Local scheduled runner. Bind program files, host, interpreter, configuration and target."""

from __future__ import annotations
import hashlib
import logging
from pathlib import Path
import socket
import sys
from .local import now, read, save, snapshot, fingerprint
from .planning import configuration, validate
from .morning import run, SUPPORTED
from .nav import identity


def source_id(project):
    roots = [
        "alphahome",
        "scripts/maintenance",
        "scripts/production/data_updaters",
        "scripts/governance",
    ]
    files = [
        project / "pyproject.toml",
        project / "uv.lock",
        project / "scripts/analysis/tinysoft_cashflow48_probe.py",
    ]
    for rel in roots:
        for file in (project / rel).rglob("*"):
            if (
                file.is_file()
                and file.suffix in {".py", ".sql", ".json", ".csv", ".yaml"}
                and not set(file.relative_to(project).parts)
                & {
                    "logs",
                    "__pycache__",
                    "artifacts",
                    ".venv",
                    "output",
                    "dist",
                    "build",
                }
            ):
                files.append(file)
    return fingerprint(
        {
            x.relative_to(project)
            .as_posix(): hashlib.sha256(x.read_bytes())
            .hexdigest()
            for x in sorted(files)
        }
    )


def host_binding(project, *, scope="morning"):
    from alphahome import __version__
    from alphahome.common.run_models import target_fingerprint
    from alphahome.common.config_manager import get_database_url

    project = project.resolve()
    if project != Path(__file__).resolve().parents[2]:
        raise RuntimeError("wrong_runtime")
    cfg, reg = configuration()
    validate(cfg, reg)
    with snapshot() as q:
        target = identity(q)
        if scope == "macro":
            from .macro_intake import schema

            target = schema(q)
    return dict(
        host=socket.gethostname(),
        scope=scope,
        version=__version__,
        source=source_id(project),
        config=fingerprint([cfg, reg]),
        db=target,
        role=target_fingerprint(get_database_url()),
        interpreter=str(Path(sys.executable).resolve().parent),
        project=str(project),
    )


def main(argv=None):
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--bind", action="store_true")
    parser.add_argument("--scope", choices=["morning", "macro"], default="morning")
    parser.add_argument(
        "--action", choices=list(SUPPORTED) + ["preflight", "macro", "macro-preview"]
    )
    parser.add_argument("--expect")
    args = parser.parse_args(argv)
    root = args.state.resolve()
    if not args.state.is_absolute() or not root.drive or root.drive.startswith("\\\\"):
        raise ValueError("local_absolute_state_path_required")
    binding_file = root / "binding.json"
    project = Path(__file__).resolve().parents[2]
    if args.bind:
        if args.action or args.expect or binding_file.exists():
            raise ValueError("refuse_implicit_rebind")
        binding = dict(**host_binding(project, scope=args.scope), state=str(root))
        save(binding_file, binding)
        print(fingerprint(binding))
        return 0
    if not args.expect or not args.action:
        raise ValueError("missing_action_or_binding")
    logging.disable(logging.CRITICAL)
    try:
        actual = dict(**host_binding(project, scope=args.scope), state=str(root))
        if actual != read(binding_file) or fingerprint(actual) != args.expect:
            raise ValueError("binding_changed")
        if args.action == "preflight":
            return 0
        if args.scope == "macro":
            if args.action not in ("macro", "macro-preview"):
                raise ValueError("action_scope")
            from .macro_intake import run_macro

            result = run_macro(root, actual["db"], execute=args.action == "macro")
        else:
            result = run(root, args.action, armed=True)
        return {"completed": 0, "closed": 0, "passed": 0, "partial": 2, "alert": 3}.get(
            result["state"], 1
        )
    except Exception as exc:
        save(
            root / "errors" / (now().strftime("%Y%m%dT%H%M%S%f") + ".json"),
            dict(action=args.action, error=type(exc).__name__, at=now()),
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
