use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyFloat, PyInt, PyList, PyString};

struct Trade {
    price: f64,
    volume: f64,
    is_sell: bool,
    timestamp: i64,
}

type RawGroup = (Vec<f64>, Vec<f64>, Vec<i64>, f64, f64);

fn build_trade(price: f64, volume: f64, side: &str, timestamp: i64) -> Result<Trade, &'static str> {
    if !price.is_finite() || !volume.is_finite() || price <= 0.0 || volume <= 0.0 {
        return Err("expected positive finite prices and volumes");
    }
    if !(price * volume).is_finite() {
        return Err("notional overflow in heatmap trade");
    }
    let is_sell = match side {
        "buy" => false,
        "sell" => true,
        _ => return Err("expected a normalized trade side"),
    };
    Ok(Trade {
        price,
        volume,
        is_sell,
        timestamp,
    })
}

fn collect_group(trades: &[Trade]) -> Result<RawGroup, &'static str> {
    let mut prices = Vec::with_capacity(trades.len());
    let mut volumes = Vec::with_capacity(trades.len());
    let mut timestamps = Vec::with_capacity(trades.len());
    let mut buy_volume = 0.0;
    let mut sell_volume = 0.0;

    for trade in trades {
        prices.push(trade.price);
        volumes.push(trade.volume);
        timestamps.push(trade.timestamp);
        if trade.is_sell {
            sell_volume += trade.volume;
        } else {
            buy_volume += trade.volume;
        }
        if !buy_volume.is_finite() || !sell_volume.is_finite() {
            return Err("volume accumulator overflow in heatmap group");
        }
    }
    Ok((prices, volumes, timestamps, buy_volume, sell_volume))
}

fn group_trades(
    mut trades: Vec<Trade>,
    threshold_pct: f64,
    min_trades: usize,
) -> Result<Vec<RawGroup>, &'static str> {
    if !threshold_pct.is_finite() || threshold_pct < 0.0 {
        return Err("expected a finite non-negative cluster threshold");
    }

    // Stable sorting preserves the accumulation order at equal prices.
    trades.sort_by(|a, b| a.price.total_cmp(&b.price));
    let count = trades.len();
    let mut groups = Vec::new();
    let Some(first) = trades.first() else {
        return Ok(groups);
    };
    let mut start = 0;
    let mut price_sum = first.price;

    for (index, trade) in trades.iter().enumerate().skip(1) {
        let center = price_sum / (index - start) as f64;
        let threshold = (center * threshold_pct).max(0.01);
        if !center.is_finite() || !threshold.is_finite() {
            return Err("center/threshold overflow in heatmap grouping");
        }
        if (trade.price - center).abs() <= threshold {
            price_sum += trade.price;
            if !price_sum.is_finite() {
                return Err("price accumulator overflow in heatmap grouping");
            }
        } else {
            if index - start >= min_trades {
                groups.push(collect_group(&trades[start..index])?);
            }
            start = index;
            price_sum = trade.price;
        }
    }
    if count - start >= min_trades {
        groups.push(collect_group(&trades[start..])?);
    }
    Ok(groups)
}

#[pyfunction]
pub(crate) fn liquidity_heatmap_groups(
    prices: &Bound<'_, PyList>,
    volumes: &Bound<'_, PyList>,
    sides: &Bound<'_, PyList>,
    timestamps: &Bound<'_, PyList>,
    threshold_pct: f64,
    min_trades: usize,
) -> PyResult<Vec<RawGroup>> {
    if !threshold_pct.is_finite() || threshold_pct < 0.0 {
        return Err(PyValueError::new_err(
            "expected a finite non-negative cluster threshold",
        ));
    }
    let count = prices.len();
    if volumes.len() != count || sides.len() != count || timestamps.len() != count {
        return Err(PyValueError::new_err(
            "heatmap columns must have equal lengths",
        ));
    }

    let mut trades = Vec::with_capacity(count);
    let columns = prices
        .iter()
        .zip(volumes.iter())
        .zip(sides.iter())
        .zip(timestamps.iter());
    for (((price, volume), side), timestamp) in columns {
        let price = price.cast_exact::<PyFloat>()?.value();
        let volume = volume.cast_exact::<PyFloat>()?.value();
        let side = side.cast_exact::<PyString>()?.to_str()?;
        let timestamp = timestamp.cast_exact::<PyInt>()?.extract::<i64>()?;
        trades.push(build_trade(price, volume, side, timestamp).map_err(PyValueError::new_err)?);
    }

    group_trades(trades, threshold_pct, min_trades).map_err(PyValueError::new_err)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_trades(entries: &[(f64, f64, &str, i64)]) -> Result<Vec<Trade>, &'static str> {
        entries
            .iter()
            .map(|&(p, v, s, t)| build_trade(p, v, s, t))
            .collect()
    }

    #[test]
    fn valid_heatmap_groups_preserve_clustering_and_finiteness() {
        let trades = mk_trades(&[
            (102.0, 3.0, "sell", 3),
            (100.0, 1.0, "buy", 1),
            (100.05, 2.0, "sell", 2),
            (102.02, 1.0, "buy", 4),
            (150.0, 5.0, "buy", 5),
        ])
        .expect("valid trades");

        let groups = group_trades(trades, 0.01, 2).expect("valid grouping");
        assert_eq!(groups.len(), 2);

        // Grupo 1: [100.0, 100.05] (buy=1.0, sell=2.0)
        assert_eq!(groups[0].0, vec![100.0, 100.05]);
        assert!((groups[0].3 - 1.0).abs() < 1e-12);
        assert!((groups[0].4 - 2.0).abs() < 1e-12);

        // Grupo 2: [102.0, 102.02] (buy=1.0, sell=3.0)
        assert_eq!(groups[1].0, vec![102.0, 102.02]);
        assert!((groups[1].3 - 1.0).abs() < 1e-12);
        assert!((groups[1].4 - 3.0).abs() < 1e-12);

        for (prices, volumes, _, buy_vol, sell_vol) in groups {
            assert!(prices.iter().all(|v| v.is_finite()));
            assert!(volumes.iter().all(|v| v.is_finite()));
            assert!(buy_vol.is_finite() && sell_vol.is_finite());
        }
    }

    #[test]
    fn heatmap_rejects_non_finite_zero_and_notional_overflow() {
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 0.0, -1.0] {
            assert!(build_trade(bad, 1.0, "buy", 1).is_err());
            assert!(build_trade(100.0, bad, "buy", 1).is_err());
        }
        assert!(build_trade(1e308, 1e308, "buy", 1).is_err());
        assert!(build_trade(100.0, 1.0, "unknown", 1).is_err());

        for bad_thresh in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.01] {
            let trades = mk_trades(&[(100.0, 1.0, "buy", 1)]).unwrap();
            assert!(group_trades(trades, bad_thresh, 1).is_err());
        }
    }

    #[test]
    fn heatmap_rejects_accumulator_and_threshold_overflows() {
        // price_sum overflow no agrupamento
        let price_overflow = mk_trades(&[(1e308, 1.0, "buy", 1), (1e308, 1.0, "buy", 2)]).unwrap();
        assert!(group_trades(price_overflow, 0.01, 2).is_err());

        // center * threshold_pct overflow antes mesmo de atingir min_trades
        let thresh_overflow = mk_trades(&[
            (1.0, 1.0, "buy", 1),
            (1.0, 1.0, "buy", 2),
            (1e307, 1.0, "buy", 3),
            (1e307, 1.0, "buy", 4),
        ])
        .unwrap();
        assert!(group_trades(thresh_overflow, 100.0, 3).is_err());

        // buy_volume / sell_volume overflow no collect_group (notional individual finito)
        let buy_overflow = mk_trades(&[(1.0, 1e308, "buy", 1), (1.0, 1e308, "buy", 2)]).unwrap();
        assert!(group_trades(buy_overflow, 0.01, 2).is_err());

        let sell_overflow = mk_trades(&[(1.0, 1e308, "sell", 1), (1.0, 1e308, "sell", 2)]).unwrap();
        assert!(group_trades(sell_overflow, 0.01, 2).is_err());
    }

    #[test]
    fn heatmap_valid_boundary_and_equal_price_order_match_legacy_behavior() {
        let trades = mk_trades(&[
            (100.0, 1.0, "buy", 10),
            (100.0, 2.0, "sell", 20),
            (101.0, 3.0, "buy", 30),
            (200.0, 4.0, "sell", 40),
        ])
        .unwrap();

        let groups = group_trades(trades, 0.01, 2).expect("valid grouping");
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].0, vec![100.0, 100.0, 101.0]);
        assert_eq!(groups[0].1, vec![1.0, 2.0, 3.0]);
        assert_eq!(groups[0].2, vec![10, 20, 30]);
        assert!((groups[0].3 - 4.0).abs() < 1e-12);
        assert!((groups[0].4 - 2.0).abs() < 1e-12);
    }
}
