import json

import pytest

from lib.obs import get_logger, stage

REQUIRED = {"ts", "level", "event", "pipeline", "job", "run_id"}


def read(capsys):
    return [json.loads(x) for x in capsys.readouterr().out.splitlines() if x.strip()]


def test_every_line_is_json_with_correlation_fields(capsys):
    log = get_logger("test_job")
    log.info("hello", extra={"event": "hello", "fields": {"rows": 1}})
    lines = read(capsys)
    assert lines and all(REQUIRED <= set(x) for x in lines)
    assert lines[-1]["rows"] == 1


def test_stage_logs_duration_and_metrics(capsys):
    log = get_logger("test_job")
    with stage(log, "write", target="t") as m:
        m["rows_changed"] = 3
    done = read(capsys)[-1]
    assert done["event"] == "write_finished"
    assert done["rows_changed"] == 3 and done["target"] == "t"
    assert isinstance(done["duration_ms"], int)


def test_stage_failure_logs_error_and_reraises(capsys):
    log = get_logger("test_job")
    with pytest.raises(ValueError):
        with stage(log, "validate"):
            raise ValueError("3 bad rows")
    err = read(capsys)[-1]
    assert err["event"] == "validate_failed" and err["level"] == "ERROR"
    assert err["error"]["type"] == "ValueError" and "3 bad rows" in err["error"]["message"]