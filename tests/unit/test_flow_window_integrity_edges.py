from flow_analyzer.core import FlowAnalyzer


NOW_MS = 1_000_000
WINDOW_MS = 60_000
START_MS = NOW_MS - WINDOW_MS


def _analyzer() -> FlowAnalyzer:
    analyzer = FlowAnalyzer()
    analyzer.net_flow_windows_min = [1]
    return analyzer


def _snapshot(
    timestamps,
    *,
    first_trade_ts: int,
    capacity_evictions: int = 0,
    last_capacity_eviction_ts: int = 0,
    time_pruned_max_ts=None,
):
    return {
        "flow_trades": [{"ts": ts} for ts in timestamps],
        "_flow_first_trade_ts": first_trade_ts,
        "_flow_trades_capacity_evictions_total": capacity_evictions,
        "_flow_trades_last_capacity_eviction_ts": last_capacity_eviction_ts,
        "_time_pruned_max_ts": time_pruned_max_ts,
    }


def test_t1_start_edge_silence_with_history_is_full():
    analyzer = _analyzer()
    snap = _snapshot(
        [START_MS + 1_500, NOW_MS],
        first_trade_ts=START_MS - 10_000,
    )
    integ = analyzer._get_flow_window_integrity(snap, NOW_MS)
    assert integ["1m"]["status"] == "FULL"
    assert integ["1m"]["effective_coverage_pct"] == 100.0
    assert integ["1m"]["is_temporal_coverage_valid"] is True


def test_t2_end_edge_silence_with_post_now_trade_is_full():
    analyzer = _analyzer()
    snap = _snapshot(
        [START_MS, NOW_MS - 1_500, NOW_MS + 500],
        first_trade_ts=START_MS - 10_000,
    )
    integ = analyzer._get_flow_window_integrity(snap, NOW_MS)
    assert integ["1m"]["status"] == "FULL"
    assert integ["1m"]["effective_coverage_pct"] == 100.0
    assert integ["1m"]["is_temporal_coverage_valid"] is True


def test_t3_start_edge_without_prior_history_stays_warming_up():
    analyzer = _analyzer()
    oldest = START_MS + 1_500
    snap = _snapshot(
        [oldest, NOW_MS],
        first_trade_ts=oldest,
    )
    integ = analyzer._get_flow_window_integrity(snap, NOW_MS)
    assert integ["1m"]["status"] == "WARMING_UP"
    assert integ["1m"]["is_temporal_coverage_valid"] is False


def test_t4a_start_edge_at_tolerance_2000ms_is_full():
    analyzer = _analyzer()
    snap = _snapshot(
        [START_MS + 2_000, NOW_MS],
        first_trade_ts=START_MS - 10_000,
    )
    integ = analyzer._get_flow_window_integrity(snap, NOW_MS)
    assert integ["1m"]["status"] == "FULL"
    assert integ["1m"]["effective_coverage_pct"] == 100.0
    assert integ["1m"]["is_temporal_coverage_valid"] is True


def test_t4b_start_edge_beyond_tolerance_2001ms_stays_warming_up():
    analyzer = _analyzer()
    snap = _snapshot(
        [START_MS + 2_001, NOW_MS],
        first_trade_ts=START_MS - 10_000,
    )
    integ = analyzer._get_flow_window_integrity(snap, NOW_MS)
    assert integ["1m"]["status"] == "WARMING_UP"
    assert integ["1m"]["is_temporal_coverage_valid"] is False


def test_t5_end_edge_without_post_now_trade_stays_warming_up():
    analyzer = _analyzer()
    snap = _snapshot(
        [START_MS, NOW_MS - 1_500],
        first_trade_ts=START_MS - 10_000,
    )
    integ = analyzer._get_flow_window_integrity(snap, NOW_MS)
    assert integ["1m"]["status"] == "WARMING_UP"
    assert integ["1m"]["is_temporal_coverage_valid"] is False


def test_t6_time_prune_inside_window_remains_truncated():
    analyzer = _analyzer()
    snap = _snapshot(
        [START_MS + 1_500, NOW_MS],
        first_trade_ts=START_MS - 10_000,
        time_pruned_max_ts=START_MS,
    )
    integ = analyzer._get_flow_window_integrity(snap, NOW_MS)
    assert integ["1m"]["status"] == "TRUNCATED"
    assert integ["1m"]["is_temporal_coverage_valid"] is False


def test_t7_capacity_eviction_inside_window_remains_capacity_truncated():
    analyzer = _analyzer()
    snap = _snapshot(
        [START_MS + 1_500, NOW_MS],
        first_trade_ts=START_MS - 60_000,
        capacity_evictions=1,
        last_capacity_eviction_ts=START_MS,
    )
    integ = analyzer._get_flow_window_integrity(snap, NOW_MS)
    assert integ["1m"]["status"] == "CAPACITY_TRUNCATED"
    assert integ["1m"]["is_temporal_coverage_valid"] is False


def test_t8_recent_session_start_stays_warming_up_near_50_pct():
    analyzer = _analyzer()
    first_ts = START_MS + 30_000
    snap = _snapshot(
        [first_ts, NOW_MS],
        first_trade_ts=first_ts,
    )
    integ = analyzer._get_flow_window_integrity(snap, NOW_MS)
    assert integ["1m"]["status"] == "WARMING_UP"
    assert 49.0 <= integ["1m"]["effective_coverage_pct"] <= 51.0
    assert integ["1m"]["is_temporal_coverage_valid"] is False


def test_t9_recent_capacity_eviction_within_tol_stays_warming_up():
    analyzer = _analyzer()
    snap = _snapshot(
        [START_MS + 1_000, NOW_MS],
        first_trade_ts=1,
        capacity_evictions=1,
        last_capacity_eviction_ts=START_MS - 1,
    )
    integ = analyzer._get_flow_window_integrity(snap, NOW_MS)
    assert integ["1m"]["status"] == "WARMING_UP"
    assert integ["1m"]["is_temporal_coverage_valid"] is False


def test_t10_old_capacity_eviction_beyond_tol_allows_start_edge_full():
    analyzer = _analyzer()
    snap = _snapshot(
        [START_MS + 1_500, NOW_MS],
        first_trade_ts=START_MS - 60_000,
        capacity_evictions=1,
        last_capacity_eviction_ts=START_MS - 10_000,
    )
    integ = analyzer._get_flow_window_integrity(snap, NOW_MS)
    assert integ["1m"]["status"] == "FULL"
    assert integ["1m"]["effective_coverage_pct"] == 100.0
    assert integ["1m"]["is_temporal_coverage_valid"] is True
