import runpy
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest


@pytest.fixture
def example():
    pytest.importorskip("matplotlib")
    pytest.importorskip("numpy")
    path = Path(__file__).resolve().parents[2] / "examples" / "rate_limit_distribution.py"
    return SimpleNamespace(**runpy.run_path(str(path)))


def test_idle_gap_uses_measured_batch_completion(example, monkeypatch):
    clock = Mock()
    clock.perf_counter.side_effect = [100.0, 100.1, 100.2, 100.25, 100.8, 100.9]
    resolver = Mock()
    resolver.__enter__ = Mock(return_value=resolver)
    resolver.__exit__ = Mock(return_value=False)
    resolver.resolve.side_effect = [[object(), object()], [object()]]
    monkeypatch.setitem(example.run.__globals__, "time", clock)
    monkeypatch.setattr(example.p, "Resolver", Mock(return_value=resolver))

    measurement = example.run(SimpleNamespace(ns=("127.0.0.1", 53)), burst=500)

    assert measurement.arrivals == pytest.approx([0.1, 0.2, 0.9])
    assert measurement.idle_start == pytest.approx(0.25)
    assert measurement.idle_end == pytest.approx(0.8)
    clock.sleep.assert_called_once_with(example.IDLE_GAP)


def test_waveform_counts_and_idle_span(example):
    measurement = example.Measurement([0.001, 0.002, 0.045, 0.1], 0.01, 0.04)
    fig, ax = example.plt.subplots()
    ax.axvspan = Mock(wraps=ax.axvspan)
    try:
        example.plot(ax, measurement, "test", 0.1)
        upper = ax.patches[0].get_data()
        lower = ax.patches[1].get_data()
        assert upper.values.tolist() == [2, 0, 1, 0, 1]
        assert lower.values.tolist() == [-2, 0, -1, 0, -1]
        assert sum(upper.values) == len(measurement.arrivals)
        assert upper.edges.tolist() == pytest.approx([0, .02, .04, .06, .08, .1])
        assert ax.axvspan.call_args.args == (measurement.idle_start, measurement.idle_end)
    finally:
        example.plt.close(fig)


def test_main_expands_window_and_shares_scales(example, monkeypatch):
    measurement = example.Measurement([0.1, 3.17], 0.2, 0.7)
    monkeypatch.setitem(example.main.__globals__, "run", Mock(return_value=measurement))
    plot = Mock()
    monkeypatch.setitem(example.main.__globals__, "plot", plot)
    monkeypatch.setattr(example.plt.Figure, "savefig", Mock())

    example.main()

    top, bottom = [call.args[0] for call in plot.call_args_list]
    assert [call.args[3] for call in plot.call_args_list] == pytest.approx([3.18, 3.18])
    assert top.get_shared_x_axes().joined(top, bottom)
    assert top.get_shared_y_axes().joined(top, bottom)
