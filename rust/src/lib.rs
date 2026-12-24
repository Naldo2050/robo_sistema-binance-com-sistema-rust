use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyFloat, PyList, PyTuple};

mod liquidity_heatmap;

type MicrostructureMetrics = (Option<f64>, Option<f64>, Option<f64>, Option<f64>);

struct SideAccumulator {
    best_price: f64,
    is_bid: bool,
    total_qty: f64,
    total_notional: f64,
    weighted_distance: f64,
}

impl SideAccumulator {
    fn new(best_price: f64, is_bid: bool) -> Self {
        Self {
            best_price,
            is_bid,
            total_qty: 0.0,
            total_notional: 0.0,
            weighted_distance: 0.0,
        }
    }

    fn push(&mut self, price: f64, qty: f64) -> Result<(), &'static str> {
        if !price.is_finite() || !qty.is_finite() {
            return Err("expected finite prices and quantities");
        }
        if price <= 0.0 || qty <= 0.0 {
            return Ok(());
        }

        let notional = price * qty;
        if !notional.is_finite() {
            return Err("notional overflow in microstructure level");
        }
        self.total_qty += qty;
        self.total_notional += notional;
        if !self.total_qty.is_finite() || !self.total_notional.is_finite() {
            return Err("accumulator overflow in microstructure");
        }
        if self.best_price > 0.0 {
            let distance = if self.is_bid {
                self.best_price - price
            } else {
                price - self.best_price
            };
            let distance_bps = (distance / self.best_price) * 10_000.0;
            if !distance_bps.is_finite() {
                return Err("distance overflow in microstructure");
            }
            self.weighted_distance += distance_bps * notional;
            if !self.weighted_distance.is_finite() {
                return Err("weighted distance overflow in microstructure");
            }
        }
        Ok(())
    }

    fn finish(self) -> Result<(Option<f64>, Option<f64>), &'static str> {
        let vwap = (self.total_qty > 0.0).then(|| self.total_notional / self.total_qty);
        let avg_distance = (self.best_price > 0.0 && self.total_notional > 0.0)
            .then(|| self.weighted_distance / self.total_notional);
        if vwap.is_some_and(|value| !value.is_finite())
            || avg_distance.is_some_and(|value| !value.is_finite())
        {
            return Err("non-finite result in microstructure");
        }
        Ok((vwap, avg_distance))
    }
}

fn side_metrics(
    levels: &Bound<'_, PyList>,
    best_price: f64,
    is_bid: bool,
) -> PyResult<(Option<f64>, Option<f64>)> {
    let mut acc = SideAccumulator::new(best_price, is_bid);

    for level in levels.iter() {
        let level = level.cast_exact::<PyTuple>()?;
        let [price, qty] = level.as_slice() else {
            return Err(PyTypeError::new_err("expected a (price, quantity) pair"));
        };
        let price = price.cast_exact::<PyFloat>()?.value();
        let qty = qty.cast_exact::<PyFloat>()?.value();
        acc.push(price, qty).map_err(PyValueError::new_err)?;
    }

    acc.finish().map_err(PyValueError::new_err)
}

#[pyfunction]
fn orderbook_microstructure(
    bids: &Bound<'_, PyList>,
    asks: &Bound<'_, PyList>,
    best_bid: f64,
    best_ask: f64,
) -> PyResult<MicrostructureMetrics> {
    if !best_bid.is_finite() || !best_ask.is_finite() {
        return Err(PyValueError::new_err("expected finite best bid and ask"));
    }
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
    )?)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn compute_microstructure(
        bids: &[(f64, f64)],
        asks: &[(f64, f64)],
        best_bid: f64,
        best_ask: f64,
    ) -> Result<MicrostructureMetrics, &'static str> {
        if !best_bid.is_finite() || !best_ask.is_finite() {
            return Err("expected finite best bid and ask");
        }
        let mut bid_acc = SideAccumulator::new(best_bid, true);
        for &(price, qty) in bids {
            bid_acc.push(price, qty)?;
        }
        let mut ask_acc = SideAccumulator::new(best_ask, false);
        for &(price, qty) in asks {
            ask_acc.push(price, qty)?;
        }
        let (vwap_bid, bid_distance) = bid_acc.finish()?;
        let (vwap_ask, ask_distance) = ask_acc.finish()?;
        Ok((vwap_bid, vwap_ask, bid_distance, ask_distance))
    }

    #[test]
    fn valid_microstructure_matches_expected_vwap_and_distances() {
        let bids = [(100.0, 2.0), (99.0, 3.0), (98.0, 0.0)];
        let asks = [(101.0, 1.0), (102.0, 4.0)];

        let (vwap_bid, vwap_ask, bid_dist, ask_dist) =
            compute_microstructure(&bids, &asks, 100.0, 101.0).expect("valid book");

        let expected_bid_vwap = (100.0 * 2.0 + 99.0 * 3.0) / 5.0;
        let expected_ask_vwap = (101.0 * 1.0 + 102.0 * 4.0) / 5.0;
        let expected_bid_dist = (((100.0 - 99.0) / 100.0) * 10_000.0 * 297.0) / 497.0;
        let expected_ask_dist = (((102.0 - 101.0) / 101.0) * 10_000.0 * 408.0) / 509.0;

        assert!((vwap_bid.unwrap() - expected_bid_vwap).abs() < 1e-12);
        assert!((vwap_ask.unwrap() - expected_ask_vwap).abs() < 1e-12);
        assert!((bid_dist.unwrap() - expected_bid_dist).abs() < 1e-12);
        assert!((ask_dist.unwrap() - expected_ask_dist).abs() < 1e-12);
    }

    #[test]
    fn microstructure_rejects_non_finite_inputs() {
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(compute_microstructure(&[(bad, 1.0)], &[(101.0, 1.0)], 100.0, 101.0).is_err());
            assert!(
                compute_microstructure(&[(100.0, bad)], &[(101.0, 1.0)], 100.0, 101.0).is_err()
            );
            assert!(compute_microstructure(&[(100.0, 1.0)], &[(101.0, 1.0)], bad, 101.0).is_err());
            assert!(compute_microstructure(&[(100.0, 1.0)], &[(101.0, 1.0)], 100.0, bad).is_err());
        }
    }

    #[test]
    fn microstructure_rejects_notional_and_accumulator_overflows() {
        // Preço * quantidade -> overflow
        assert!(compute_microstructure(&[(1e308, 1e308)], &[(101.0, 1.0)], 1e308, 101.0).is_err());
        // Acumulador de notional -> overflow
        assert!(
            compute_microstructure(&[(1e308, 1.0), (1e308, 1.0)], &[(101.0, 1.0)], 1e308, 101.0)
                .is_err()
        );
        // Acumulador de quantidade -> overflow
        assert!(
            compute_microstructure(&[(1.0, 1e308), (1.0, 1e308)], &[(101.0, 1.0)], 1.0, 101.0)
                .is_err()
        );
        // Distância ponderada -> overflow mesmo com notional finito
        assert!(
            compute_microstructure(
                &[(1e306, 1.0), (9.5e305, 1.0)],
                &[(101.0, 1.0)],
                1e306,
                101.0
            )
            .is_err()
        );
        // distance_bps -> overflow por referência minúscula
        assert!(compute_microstructure(&[(100.0, 1.0)], &[(101.0, 1.0)], 1e-308, 101.0).is_err());
    }

    #[test]
    fn microstructure_handles_zero_qty_and_missing_reference_price() {
        let zero_qty = compute_microstructure(&[(99.0, 0.0)], &[(101.0, 0.0)], 99.0, 101.0)
            .expect("zero qty returns None");
        assert_eq!(zero_qty, (None, None, None, None));

        let no_base =
            compute_microstructure(&[(0.0, 1.0), (99.0, 2.0)], &[(101.0, 1.0)], 0.0, 101.0)
                .expect("missing best_bid returns None distance");
        assert_eq!(no_base.0, Some(99.0));
        assert_eq!(no_base.2, None);

        let empty = compute_microstructure(&[], &[], 0.0, 0.0).expect("empty book");
        assert_eq!(empty, (None, None, None, None));
    }
}
