"""refresh.py window handoff and early exits, with the cluster/db/venv steps mocked."""

import json
import os
import tempfile
import time
from pathlib import Path

import pytest

_ROOT = Path(tempfile.mkdtemp(prefix="refresh-flow-"))
os.environ.update(
    {
        "STATE": str(_ROOT / "state"),
        "WORK": str(_ROOT / "work"),
        "IMAGES": str(_ROOT / "images"),
        "FLAG": str(_ROOT / "flag"),
        "DATABASE_URL": "mysql://u:p@h:3306/db",
        "LIVE_URL": "http://live.invalid",
    }
)
(_ROOT / "images").mkdir()

import baseline  # noqa: E402
import refresh as R  # noqa: E402

RECENT = time.strftime(
    "%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - 86400)
)  # a head older than 9 days is a stale one
HEAD = {"hash": "a" * 32, "time": RECENT}
LIVE = 1111


@pytest.fixture
def rig(monkeypatch):
    log: list[str] = []
    st = R.STATE
    for d in list(st.iterdir()):
        if d.name != "runs":
            import shutil

            shutil.rmtree(d, ignore_errors=True) if d.is_dir() else d.unlink()
    (st / "deployed-ids.parquet").write_bytes(b"ids")
    (st / "deployed.json").write_text(
        json.dumps(
            {
                "version": LIVE,
                "commit": "a" * 32,
                "commitTime": RECENT,
                "deployedAt": "2026-10-28T00:00:00Z",
            }
        )
    )
    R._flag_held = False
    R._keeper_stop.clear()
    R.FLAG.write_text("0\n")

    def flag_value() -> int:
        return int(R.FLAG.read_text())

    monkeypatch.setattr(
        baseline,
        "fetch_live",
        lambda url, tries=3: {"version": LIVE, "snapshot": "2026-10-27"},
    )
    monkeypatch.setattr(R, "prep_deps", lambda: log.append("deps"))
    monkeypatch.setattr(R, "restore_hf", lambda: None)
    monkeypatch.setattr(R, "pin_head", lambda: dict(HEAD))
    monkeypatch.setattr(R, "pods", lambda sel=None: [])
    monkeypatch.setattr(
        R,
        "kube",
        lambda *a, **k: {
            "status": {"startTime": "2026-10-27T09:00:00Z", "conditions": []}
        },
    )

    def restart(reason):
        log.append(f"restart_dolt flag_held={flag_value() > time.time()}")

    monkeypatch.setattr(R, "restart_dolt", restart)
    real_clear = R.flag_clear

    def clear():
        log.append(f"flag_clear (held={R._flag_held})")
        real_clear()

    monkeypatch.setattr(R, "flag_clear", clear)
    real_open = R.flag_open

    def opn():
        log.append("flag_open")
        real_open()

    monkeypatch.setattr(R, "flag_open", opn)
    return log, flag_value


def test_flag_is_the_first_thing_and_unchanged_head_ends_the_run_without_a_restart(rig):
    log, flag_value = rig
    assert R.main() == 0
    assert log[0] == "flag_open"
    assert not any(x.startswith("restart_dolt") for x in log), (
        log
    )  # nothing was read from Dolt: no heap to free
    assert flag_value() == 0 and "flag_clear (held=True)" in log
    assert not (R.STATE / "extract/new").exists()
    assert (
        json.loads((R.STATE / "runs" / f"{R.RUN_ID}.json").read_text())["noop"] is True
    )


def test_stale_unchanged_head_fails_the_job(rig):
    log, flag_value = rig
    dj = json.loads((R.STATE / "deployed.json").read_text())
    dj["commitTime"] = "2026-10-01T00:00:00Z"  # same commit, much older than 9 days
    (R.STATE / "deployed.json").write_text(json.dumps(dj))
    assert R.main() == 1
    assert flag_value() == 0 and not any(x.startswith("restart_dolt") for x in log)


def test_unknown_live_version_fails_loudly_and_releases_the_flag(rig, monkeypatch):
    log, flag_value = rig
    monkeypatch.setattr(baseline, "fetch_live", lambda url, tries=3: {"version": 9999})
    assert R.main() == 1
    assert log[0] == "flag_open" and flag_value() == 0
    assert "deps" not in log  # failed before anything expensive


def test_flag_held_through_the_post_extract_dolt_restart(rig, monkeypatch):
    log, flag_value = rig
    monkeypatch.setattr(
        R, "pin_head", lambda: {"hash": "c" * 32, "time": "2026-11-01T00:22:09Z"}
    )  # a new commit

    def boom(*a, **k):
        raise RuntimeError(
            "etl exploded"
        )  # extract fails after the pin: the finally path

    monkeypatch.setattr(R, "py", boom)
    assert R.main() == 1
    i_restart = [i for i, x in enumerate(log) if x.startswith("restart_dolt")]
    assert i_restart, log
    assert all("flag_held=True" in log[i] for i in i_restart), (
        log
    )  # the scraper is still locked out while dolt-0 is deleted
    assert log.index("flag_clear (held=True)") > max(i_restart) and flag_value() == 0


def test_thumb_warning_summary_terminates(rig):
    """The exit summary re-says every THUMB-WARNING, and say() records those: it once iterated the live list forever (115M log lines)."""
    R.WARNINGS.clear()
    dj = json.loads((R.STATE / "deployed.json").read_text())
    dj["commitTime"] = time.strftime(
        "%Y-%m-%dT%H:%M:%SZ", time.gmtime()
    )  # fresh: the staleness check must not fail this run
    (R.STATE / "deployed.json").write_text(json.dumps(dj))
    R.say("THUMB-WARNING: appended packs are 10.2% of bytes")
    n = len(R.WARNINGS)
    assert R.main() == 0  # no-op run; the finally block prints the summary
    assert (
        n == 1 and len(R.WARNINGS) == 1 + 1
    )  # said once more by the summary, not unboundedly
    assert (
        json.loads((R.STATE / "runs" / f"{R.RUN_ID}.json").read_text())["noop"] is True
    )


@pytest.mark.parametrize("gate_rc", [0, 1])
def test_map_starts_from_the_live_edition_and_is_kept_only_when_deploying(
    rig, monkeypatch, gate_rc
):
    """main() from the extract to the deploy, with every tool replaced: the map step gets this build's files."""
    st, new_version, calls = R.STATE, 2222, []
    ex = st / "extract/current"
    ex.mkdir(parents=True)
    (ex / "extract.json").write_text(json.dumps(HEAD))
    for v in (LIVE, LIVE + 5):  # the second was built but never went live
        (st / f"map/{v}").mkdir(parents=True)
        (st / f"map/{v}/rows.parquet").write_text(str(v))
    monkeypatch.setattr(R, "REUSE", True)
    monkeypatch.setattr(R, "DRY", False)
    monkeypatch.setattr(R, "save_hf", lambda: None)
    monkeypatch.setattr(R, "save_cache", lambda name: None)
    monkeypatch.setattr(R, "live_manifest", lambda: {"version": new_version})
    monkeypatch.setattr(
        R.subprocess,
        "run",
        lambda *a, **k: type("P", (), {"returncode": 0, "stdout": "0\n"}),
    )
    monkeypatch.setattr(baseline, "write_pending", lambda *a, **k: None)
    monkeypatch.setattr(baseline, "promote", lambda s: log_deploy.append("promoted"))
    log_deploy: list[str] = []

    def sh(cmd, env=None, **k):
        if cmd[0] == "bash":
            data = Path(env["DIST"]) / "data"
            data.mkdir(parents=True)
            (data / "manifest.json").write_text(json.dumps({"version": new_version}))
        elif cmd[0] == "tar":
            Path(cmd[2]).write_bytes(b"")
        elif "deploy" in cmd:
            assert (st / f"map/{new_version}/rows.parquet").exists()
            log_deploy.append("deployed")
        return 0

    def py(args, venv=None, project="refresh", env=None, **k):
        name = Path(args[0]).name
        calls.append(name)
        if name == "citymap_update.py":
            old, data, out = map(Path, args[1:4])
            assert old == st / f"map/{LIVE}" and project == "map"
            assert {p.name for p in data.iterdir()} == {
                "public-v2.parquet",
                "ids.parquet",
                "gemma2_full_f16.npy",
            }
            assert (data / "public-v2.parquet").readlink() == ex / "public-v2.parquet"
            assert env["PYTHONPATH"].endswith("mapgen/src")
            out.mkdir()
            (out / "rows.parquet").write_text("new")
        elif name == "citymap_tiles.py":
            assert args[-2].endswith("work/world_order.parquet")
            assert args[-1] == str(new_version)
            (Path(args[5]).parent / "map.json").write_text("{}")
        elif name == "gate.py":
            dist = Path(args[args.index("--dist") + 1])
            assert (dist / "map/map.json").exists()
            return gate_rc
        return 0

    monkeypatch.setattr(R, "sh", sh)
    monkeypatch.setattr(R, "py", py)
    assert R.main() == gate_rc
    assert calls[-3:] == ["citymap_update.py", "citymap_tiles.py", "gate.py"]
    kept = (st / f"map/{new_version}").exists()
    assert (kept, log_deploy) == (
        (True, ["deployed", "promoted"]) if gate_rc == 0 else (False, [])
    )
