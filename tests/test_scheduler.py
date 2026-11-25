import pytest

from aleph_scoring import __main__ as main


class _StopScheduler(Exception):
    pass


class _FakeSchedule:
    def __init__(self):
        self.interval = None
        self.scheduled_fn = None
        self.scheduled_kwargs = None

    def every(self, interval):
        self.interval = interval
        return self

    @property
    def hours(self):
        return self

    def at(self, _time):
        return self

    def do(self, fn, **kwargs):
        self.scheduled_fn = fn
        self.scheduled_kwargs = kwargs
        return self

    def run_pending(self):
        raise _StopScheduler


def test_measure_on_schedule_runs_measurements(monkeypatch):
    scheduler = _FakeSchedule()
    calls = []

    def _fake_run_measurements(*, output, publish):
        calls.append((output, publish))

    monkeypatch.setattr(main, "schedule", scheduler)
    monkeypatch.setattr(main, "run_measurements", _fake_run_measurements)

    with pytest.raises(_StopScheduler):
        main.measure_on_schedule(output=None, publish=False, log_level="INFO")

    assert calls == [(None, False)]
    assert scheduler.interval == main.settings.METRICS_DAEMON_PERIOD_HOURS
    assert scheduler.scheduled_fn is _fake_run_measurements
    assert scheduler.scheduled_kwargs == {"output": None, "publish": False}
