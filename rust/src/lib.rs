use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyFloat, PyList, PyTuple};

mod liquidity_heatmap;

type MicrostructureMetrics = (Option<f64>, Option<f64>, Option<f64>, Option<f64>);

fn side_metrics(
    levels: &Bound<'_, PyList>,
    best_price: f64,
    is_bid: bool,
) -> PyResult<(Option<f64>, Option<f64>)> {
    let mut total_qty = 0.0;
    let mut total_notional = 0.0;
    let mut weighted_distance = 0.0;

    for level in levels.iter() {
        let level = level.cast_exact::<PyTuple>()?;
        let [price, qty] = level.as_slice() else {
            return Err(PyTypeError::new_err("expected a (price, quantity) pair"));
        };
        let price = price.cast_exact::<PyFloat>()?.value();
        let qty = qty.cast_exact::<PyFloat>()?.value();
        if !price.is_finite() || !qty.is_finite() {
            return Err(PyValueError::new_err(
                "expected finite prices and quantities",
            ));
        }
        if price <= 0.0 || qty <= 0.0 {
            continue;
        }

        let notional = price * qty;
        total_qty += qty;
        total_notional += notional;
        if best_price > 0.0 {
            let distance = if is_bid {
                best_price - price
            } else {
                price - best_price
            };
            let distance_bps = (distance / best_price) * 10_000.0;
            weighted_distance += distance_bps * notional;
        }
    }

    let vwap = (total_qty > 0.0).then(|| total_notional / total_qty);
    let avg_distance =
        (best_price > 0.0 && total_notional > 0.0).then(|| weighted_distance / total_notional);
    Ok((vwap, avg_distance))
}

#[pyfunction]
fn orderbook_microstructure(
    bids: &Bound<'_, PyList>,
    asks: &Bound<'_, PyList>,
    best_bid: f64,
    best_ask: f64,
) -> PyResult<MicrostructureMetrics> {
    let (vwap_bid, bid_distance) = side_metrics(bids, best_bid, true)?;
    let (vwap_ask, ask_distance) = side_metrics(asks, best_ask, false)?;
    Ok((vwap_bid, vwap_ask, bid_distance, ask_distance))
}

#[pymodule]
fn robo_sistema_binance_native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(orderbook_microstructure, module)?)?;
    module.add_function(wrap_pyfunction!(
        liquidity_heatmap::liquidity_heatmap_groups,
        module
    )?)?;
    module.add_function(wrap_pyfunction!(
        liquidity_heatmap::liquidity_heatmap_group_buffers,
        module
    )?)
}
