import os
import subprocess
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[1]
STUB = """#!/usr/bin/env bash
echo "$*" >> "$STUB/calls"
case $1 in
  list) cat "$STUB/list" ;;
  run) printf 'Job has been submitted with JobID %032x\\n' "$(wc -l < "$STUB/calls")" ;;
  stop) [[ " $* " == *" $(cat "$STUB/fail") "* ]] && exit 1; echo "Savepoint completed." ;;
esac
"""
BARS_OLD = "a" * 32
SPREADS = "b" * 32
FEATURES = "e" * 32
ORPHAN = "d" * 32


def job_line(job_id: str, name: str, state: str) -> str:
    return f"09.12.2026 10:00:00 : {job_id} : {name} ({state})\n"


def write_metadata(directory: Path, modified: int) -> None:
    directory.mkdir(parents=True)
    metadata = directory / "_metadata"
    metadata.touch()
    os.utime(metadata, (modified, modified))


def run_script(tmp_path: Path, script: str, listing: str, fail: str = "") -> Path:
    stub = tmp_path / "stub"
    stub.mkdir()
    (stub / "list").write_text(listing)
    (stub / "fail").write_text(fail)
    (stub / "calls").touch()
    for command, body in [("flink", STUB), ("curl", "#!/usr/bin/env bash\n")]:
        executable = stub / command
        executable.write_text(body)
        executable.chmod(0o755)
    environment = {
        **os.environ,
        "PATH": f"{stub}:{os.environ['PATH']}",
        "STUB": str(stub),
        "FLINK_CHECKPOINTS": str(tmp_path / "checkpoints"),
    }
    subprocess.run(["bash", str(SCRIPTS / script)], env=environment, check=True)
    return stub / "calls"


@pytest.fixture
def submitted(tmp_path: Path) -> tuple[Path, list[str]]:
    checkpoints = tmp_path / "checkpoints"
    for name, job_id in [
        ("bars_1m", BARS_OLD),
        ("spreads_1m", SPREADS),
        ("features_10s", FEATURES),
    ]:
        (checkpoints / "jobs" / name).mkdir(parents=True)
        (checkpoints / "jobs" / name / job_id).touch()
    write_metadata(checkpoints / BARS_OLD / "chk-5", 100)
    write_metadata(checkpoints / "savepoints" / "bars_1m" / "savepoint-a-1", 200)
    write_metadata(checkpoints / SPREADS / "chk-9", 300)
    (checkpoints / SPREADS / "chk-10").mkdir()
    write_metadata(checkpoints / "savepoints" / "spreads_1m" / "savepoint-b-1", 150)
    (checkpoints / "savepoints" / "spreads_1m" / "savepoint-b-2").mkdir()
    write_metadata(checkpoints / FEATURES / "chk-3", 400)
    write_metadata(checkpoints / ORPHAN / "chk-1", 500)
    listing = job_line(BARS_OLD, "bars_1m", "FINISHED") + job_line(
        FEATURES, "features_10s", "RESTARTING"
    )
    calls = run_script(tmp_path, "submit.sh", listing)
    runs = []
    for call in calls.read_text().splitlines():
        if call.startswith("run "):
            runs.append(call)
    return checkpoints, runs


def test_restores_from_newest_metadata(submitted: tuple[Path, list[str]]) -> None:
    checkpoints, runs = submitted
    assert len(runs) == 2
    assert f"--fromSavepoint {checkpoints}/savepoints/bars_1m/savepoint-a-1 " in runs[0]
    assert f"--fromSavepoint {checkpoints}/{SPREADS}/chk-9 " in runs[1]


def test_never_allows_non_restored_state(submitted: tuple[Path, list[str]]) -> None:
    _, runs = submitted
    for run in runs:
        assert "--allowNonRestoredState" not in run


def test_keeps_restore_points_and_present_jobs(submitted: tuple[Path, list[str]]) -> None:
    checkpoints, _ = submitted
    assert (checkpoints / "savepoints" / "bars_1m" / "savepoint-a-1" / "_metadata").exists()
    assert (checkpoints / SPREADS / "chk-9" / "_metadata").exists()
    assert (checkpoints / FEATURES / "chk-3" / "_metadata").exists()
    assert (checkpoints / "jobs" / "spreads_1m" / SPREADS).exists()
    assert (checkpoints / "jobs" / "features_10s" / FEATURES).exists()


def test_records_submitted_jobs(submitted: tuple[Path, list[str]]) -> None:
    checkpoints, _ = submitted
    assert len(list((checkpoints / "jobs" / "bars_1m").iterdir())) == 1
    assert len(list((checkpoints / "jobs" / "spreads_1m").iterdir())) == 2


def test_prunes_orphans_and_superseded_restore_points(
    submitted: tuple[Path, list[str]],
) -> None:
    checkpoints, _ = submitted
    assert not (checkpoints / ORPHAN).exists()
    assert not (checkpoints / BARS_OLD).exists()
    assert not (checkpoints / "jobs" / "bars_1m" / BARS_OLD).exists()
    assert not (checkpoints / "savepoints" / "spreads_1m" / "savepoint-b-1").exists()


def test_keeps_savepoint_in_progress(submitted: tuple[Path, list[str]]) -> None:
    checkpoints, _ = submitted
    assert (checkpoints / "savepoints" / "spreads_1m" / "savepoint-b-2").exists()


def test_fresh_submit_without_metadata(tmp_path: Path) -> None:
    (tmp_path / "checkpoints" / "jobs" / "bars_1m").mkdir(parents=True)
    (tmp_path / "checkpoints" / "jobs" / "bars_1m" / BARS_OLD).touch()
    (tmp_path / "checkpoints" / BARS_OLD / "chk-2").mkdir(parents=True)
    calls = run_script(tmp_path, "submit.sh", "")
    for call in calls.read_text().splitlines():
        assert "--fromSavepoint" not in call


def test_stop_continues_after_failure(tmp_path: Path) -> None:
    listing = job_line(BARS_OLD, "bars_1m", "RUNNING") + job_line(SPREADS, "spreads_1m", "RUNNING")
    calls = run_script(tmp_path, "stop.sh", listing, fail=BARS_OLD)
    stops = []
    for call in calls.read_text().splitlines():
        if call.startswith("stop "):
            stops.append(call)
    assert len(stops) == 2
    assert stops[1].endswith(SPREADS)
    assert "--drain" not in stops[1]
