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

fn collect_group(trades: &[Trade]) -> RawGroup {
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
    }
    (prices, volumes, timestamps, buy_volume, sell_volume)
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
        if !price.is_finite() || !volume.is_finite() || price <= 0.0 || volume <= 0.0 {
            return Err(PyValueError::new_err(
                "expected positive finite prices and volumes",
            ));
        }
        let is_sell = match side.cast_exact::<PyString>()?.to_str()? {
            "buy" => false,
            "sell" => true,
            _ => return Err(PyValueError::new_err("expected a normalized trade side")),
        };
        let timestamp = timestamp.cast_exact::<PyInt>()?.extract::<i64>()?;
        trades.push(Trade {
            price,
            volume,
            is_sell,
            timestamp,
        });
    }

    // Stable sorting preserves the accumulation order at equal prices.
    trades.sort_by(|a, b| a.price.total_cmp(&b.price));
    let mut groups = Vec::new();
    let Some(first) = trades.first() else {
        return Ok(groups);
    };
    let mut start = 0;
    let mut price_sum = first.price;

    for (index, trade) in trades.iter().enumerate().skip(1) {
        let center = price_sum / (index - start) as f64;
        let threshold = (center * threshold_pct).max(0.01);
        if (trade.price - center).abs() <= threshold {
            price_sum += trade.price;
        } else {
            if index - start >= min_trades {
                groups.push(collect_group(&trades[start..index]));
            }
            start = index;
            price_sum = trade.price;
        }
    }
    if count - start >= min_trades {
        groups.push(collect_group(&trades[start..]));
    }
    Ok(groups)
}
