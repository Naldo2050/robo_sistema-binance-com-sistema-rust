use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyFloat, PyInt, PyList, PyString};

struct Trade {
    price: f64,
    volume: f64,
    is_sell: bool,
    timestamp: i64,
}

type RawGroup = (Vec<f64>, Vec<f64>, Vec<i64>, f64, f64);
type GroupBuffer<'py> = (Bound<'py, PyBytes>, usize, f64, f64);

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

fn collect_trades(
    prices: &Bound<'_, PyList>,
    volumes: &Bound<'_, PyList>,
    sides: &Bound<'_, PyList>,
    timestamps: &Bound<'_, PyList>,
) -> PyResult<Vec<Trade>> {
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
    Ok(trades)
}

fn group_trades<T>(
    trades: &mut [Trade],
    threshold_pct: f64,
    min_trades: usize,
    mut make_group: impl FnMut(&[Trade]) -> PyResult<T>,
) -> PyResult<Vec<T>> {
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
                groups.push(make_group(&trades[start..index])?);
            }
            start = index;
            price_sum = trade.price;
        }
    }
    if trades.len() - start >= min_trades {
        groups.push(make_group(&trades[start..])?);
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
    let mut trades = collect_trades(prices, volumes, sides, timestamps)?;
    group_trades(&mut trades, threshold_pct, min_trades, |group| {
        Ok(collect_group(group))
    })
}

fn pack_group<'py>(py: Python<'py>, trades: &[Trade]) -> PyResult<GroupBuffer<'py>> {
    const VALUE_BYTES: usize = std::mem::size_of::<f64>();
    let column_bytes = trades.len() * VALUE_BYTES;
    let mut buy_volume = 0.0;
    let mut sell_volume = 0.0;

    // Three contiguous columns in native byte order: f64 prices, f64 volumes, i64 timestamps.
    let data = PyBytes::new_with(py, 3 * column_bytes, |output| {
        let (prices, tail) = output.split_at_mut(column_bytes);
        let (volumes, timestamps) = tail.split_at_mut(column_bytes);
        for (index, trade) in trades.iter().enumerate() {
            let start = index * VALUE_BYTES;
            let end = start + VALUE_BYTES;
            prices[start..end].copy_from_slice(&trade.price.to_ne_bytes());
            volumes[start..end].copy_from_slice(&trade.volume.to_ne_bytes());
            timestamps[start..end].copy_from_slice(&trade.timestamp.to_ne_bytes());
            if trade.is_sell {
                sell_volume += trade.volume;
            } else {
                buy_volume += trade.volume;
            }
        }
        Ok(())
    })?;
    Ok((data, trades.len(), buy_volume, sell_volume))
}

#[pyfunction]
pub(crate) fn liquidity_heatmap_group_buffers<'py>(
    py: Python<'py>,
    prices: &Bound<'_, PyList>,
    volumes: &Bound<'_, PyList>,
    sides: &Bound<'_, PyList>,
    timestamps: &Bound<'_, PyList>,
    threshold_pct: f64,
    min_trades: usize,
) -> PyResult<Vec<GroupBuffer<'py>>> {
    let mut trades = collect_trades(prices, volumes, sides, timestamps)?;
    group_trades(&mut trades, threshold_pct, min_trades, |group| {
        pack_group(py, group)
    })
}
