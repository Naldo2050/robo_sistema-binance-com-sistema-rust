# orderbook_core/orderbook.py
import json
import math
import threading
from dataclasses import dataclass, field
from typing import List, Dict, Any, Optional, Tuple, Union
from datetime import datetime
import time

from .exceptions import OrderBookError, InvalidUpdateError

MAX_ORDERBOOK_DEPTH = 1000


@dataclass
class Order:
    """Represents a single order in the order book."""
    price: float
    quantity: float
    order_id: str = ""
    timestamp: float = 0.0

    def __post_init__(self):
        if self.timestamp == 0.0:
            self.timestamp = time.time()

    def __iter__(self):
        yield self.price
        yield self.quantity

    def __getitem__(self, index):
        return (self.price, self.quantity)[index]


@dataclass
class OrderBookUpdate:
    """Represents an update to the order book."""
    bids: List[Tuple[float, float]]  # [(price, quantity), ...]
    asks: List[Tuple[float, float]]  # [(price, quantity), ...]
    symbol: str = ""
    update_id: int = 0
    timestamp: Any = None  # float or datetime
    is_snapshot: bool = False
    sequence: Optional[int] = None  # compatibility alias for update_id

    def __post_init__(self):
        if self.timestamp is None:
            self.timestamp = datetime.now()
        elif self.timestamp == 0.0:
            self.timestamp = datetime.now()
        if self.sequence is not None and self.update_id == 0:
            self.update_id = self.sequence

    def validate(self):
        """Validate bids/asks; raises InvalidUpdateError on bad data."""
        for price, volume in self.bids:
            p, v = float(price), float(volume)
            if not math.isfinite(p) or p <= 0:
                raise InvalidUpdateError(f"Invalid bid price: {price}")
            if not math.isfinite(v) or v <= 0:
                raise InvalidUpdateError(f"Invalid bid volume: {volume}")
        for price, volume in self.asks:
            p, v = float(price), float(volume)
            if not math.isfinite(p) or p <= 0:
                raise InvalidUpdateError(f"Invalid ask price: {price}")
            if not math.isfinite(v) or v <= 0:
                raise InvalidUpdateError(f"Invalid ask volume: {volume}")
        return True


class OrderBookSnapshot:
    """Represents a complete order book snapshot."""

    def __init__(
        self,
        symbol: str,
        bids: List = None,
        asks: List = None,
        timestamp: Any = None,
        last_update_id: int = 0,
        exchange: str = "binance",
        sequence: Optional[int] = None,
        spread: Optional[float] = None,
        mid_price: Optional[float] = None,
    ):
        self.symbol = symbol
        self.bids = list(bids) if bids is not None else []
        self.asks = list(asks) if asks is not None else []
        self.timestamp = timestamp if timestamp is not None else datetime.now()
        self.exchange = exchange
        self.spread = spread
        self.mid_price = mid_price

        # Resolve last_update_id vs sequence
        if sequence is not None and last_update_id == 0:
            self.last_update_id = sequence
            self.sequence = sequence
        else:
            self.last_update_id = last_update_id
            self.sequence = sequence if sequence is not None else last_update_id

        # Compute spread/mid_price if not provided
        if self.spread is None and self.bids and self.asks:
            best_bid = float(self.bids[0][0])
            best_ask = float(self.asks[0][0])
            self.spread = best_ask - best_bid
        if self.mid_price is None and self.bids and self.asks:
            best_bid = float(self.bids[0][0])
            best_ask = float(self.asks[0][0])
            self.mid_price = (best_bid + best_ask) / 2.0

    # --- Convenience properties ---

    @property
    def best_bid(self) -> Optional[float]:
        return float(self.bids[0][0]) if self.bids else None

    @property
    def best_ask(self) -> Optional[float]:
        return float(self.asks[0][0]) if self.asks else None

    # --- Methods expected by tests ---

    def validate(self) -> bool:
        """Return True if snapshot is internally consistent."""
        if not self.bids or not self.asks:
            return False
        # bids descending
        bid_prices = [float(b[0]) for b in self.bids]
        if not all(bid_prices[i] >= bid_prices[i + 1] for i in range(len(bid_prices) - 1)):
            return False
        # asks ascending
        ask_prices = [float(a[0]) for a in self.asks]
        if not all(ask_prices[i] <= ask_prices[i + 1] for i in range(len(ask_prices) - 1)):
            return False
        # positive prices and non-negative volumes
        for price, volume in self.bids:
            if float(price) <= 0 or float(volume) < 0:
                return False
        for price, volume in self.asks:
            if float(price) <= 0 or float(volume) < 0:
                return False
        return True

    def is_too_old(self, max_age_ms: float = 5000) -> bool:
        """Return True if snapshot is older than max_age_ms milliseconds."""
        ts = self.timestamp
        if isinstance(ts, (int, float)):
            ts = datetime.fromtimestamp(ts)
        age_ms = (datetime.now() - ts).total_seconds() * 1000
        return age_ms > max_age_ms

    def to_json(self) -> str:
        """Serialize snapshot to JSON string."""
        ts = self.timestamp
        if isinstance(ts, datetime):
            ts_str = ts.isoformat()
        else:
            ts_str = datetime.fromtimestamp(ts).isoformat()
        return json.dumps({
            'symbol': self.symbol,
            'sequence': self.sequence,
            'lastUpdateId': self.last_update_id,
            'bids': [[float(p), float(q)] for p, q in self.bids],
            'asks': [[float(p), float(q)] for p, q in self.asks],
            'timestamp': ts_str,
            'spread': self.spread,
            'mid_price': self.mid_price,
            'exchange': self.exchange,
        })

    @classmethod
    def from_json(cls, json_data) -> 'OrderBookSnapshot':
        """Create snapshot from JSON string or dict."""
        if isinstance(json_data, str):
            data = json.loads(json_data)
        else:
            data = json_data

        ts_raw = data.get('timestamp', None)
        if isinstance(ts_raw, str):
            ts = datetime.fromisoformat(ts_raw)
        elif isinstance(ts_raw, (int, float)):
            ts = datetime.fromtimestamp(ts_raw)
        else:
            ts = datetime.now()

        seq = data.get('sequence', data.get('lastUpdateId', 0))
        bids_raw = data.get('bids', [])
        asks_raw = data.get('asks', [])
        bids = [(float(p), float(q)) for p, q in bids_raw]
        asks = [(float(p), float(q)) for p, q in asks_raw]

        return cls(
            symbol=data.get('symbol', 'BTCUSDT'),
            last_update_id=data.get('lastUpdateId', 0),
            sequence=seq,
            bids=bids,
            asks=asks,
            timestamp=ts,
            exchange=data.get('exchange', 'binance'),
            spread=data.get('spread'),
            mid_price=data.get('mid_price'),
        )

    def get_imbalance(self, levels: int = 10, depth: Optional[int] = None) -> Optional[float]:
        if depth is not None:
            levels = depth
        if not self.bids or not self.asks:
            return None
        bid_volume = sum(float(qty) for _, qty in self.bids[:levels])
        ask_volume = sum(float(qty) for _, qty in self.asks[:levels])
        total_volume = bid_volume + ask_volume
        if total_volume == 0:
            return 0.0
        return (bid_volume - ask_volume) / total_volume

    def get_spread(self) -> Optional[float]:
        return self.spread

    def get_mid_price(self) -> Optional[float]:
        return self.mid_price

    def get_total_bid_volume(self, levels: int = 10) -> float:
        return sum(float(qty) for _, qty in self.bids[:levels])

    def get_total_ask_volume(self, levels: int = 10) -> float:
        return sum(float(qty) for _, qty in self.asks[:levels])

    def get_orderbook_snapshot(self) -> Dict[str, Any]:
        return {
            'symbol': self.symbol,
            'lastUpdateId': self.last_update_id,
            'bids': [[float(p), float(q)] for p, q in self.bids],
            'asks': [[float(p), float(q)] for p, q in self.asks],
            'timestamp': self.timestamp,
            'exchange': self.exchange,
        }


class OrderBook:
    """Order book implementation for managing bids and asks."""

    def __init__(self, symbol: str = "BTCUSDT", max_depth: int = MAX_ORDERBOOK_DEPTH):
        if not symbol:
            raise ValueError("Symbol cannot be empty")
        if max_depth <= 0:
            raise ValueError("max_depth must be positive")

        self.symbol = symbol
        self.max_depth = max_depth
        self.bids: List[Order] = []
        self.asks: List[Order] = []
        self.last_update_id: int = 0
        self.last_update_time: datetime = datetime.now()
        self._bids_dict: Dict[float, float] = {}  # price -> quantity
        self._asks_dict: Dict[float, float] = {}  # price -> quantity
        self._bid_depth_truncated: bool = False
        self._ask_depth_truncated: bool = False
        # Fronteiras de profundidade garantida:
        # - _snapshot_bid_floor / _snapshot_ask_ceiling: limite conhecido do snapshot REST
        #   quando o snapshot pode não conter o livro inteiro da exchange.
        # - _pruned_bid_max / _pruned_ask_min: preço extremo já descartado localmente
        #   pelo hard_cap (qualquer preço <= _pruned_bid_max ou >= _pruned_ask_min
        #   pode conter níveis existentes na exchange que não receberam novo delta).
        self._snapshot_limit: Optional[int] = None
        self._snapshot_bid_floor: Optional[float] = None
        self._snapshot_ask_ceiling: Optional[float] = None
        self._pruned_bid_max: Optional[float] = None
        self._pruned_ask_min: Optional[float] = None
        self._lock = threading.RLock()
        self.circuit_breaker = None

        # Statistics
        self._update_count: int = 0
        self._total_volume_processed: float = 0.0
        self._max_depth_reached: int = 0
        self._error_count: int = 0
        self._last_update_duration: float = 0.0
        self._start_time: datetime = datetime.now()

    @property
    def last_sequence(self) -> int:
        """Compatibility alias for last_update_id."""
        return self.last_update_id

    @last_sequence.setter
    def last_sequence(self, value: int):
        self.last_update_id = value

    def _validate_update(self, update: 'OrderBookUpdate') -> None:
        """Raise InvalidUpdateError if update contains bad data."""
        update.validate()

    def update(self, update_data) -> bool:
        """Update order book. Returns False for stale sequences, raises on invalid data."""
        start = time.time()
        try:
            if self.circuit_breaker:
                result = self.circuit_breaker.execute(self._update_internal, update_data)
            else:
                result = self._update_internal(update_data)
            return result
        except (InvalidUpdateError, OrderBookError):
            self._error_count += 1
            raise
        except Exception as e:
            self._error_count += 1
            raise InvalidUpdateError(f"Failed to update order book: {e}") from e
        finally:
            self._last_update_duration = time.time() - start

    def _update_internal(self, update_data) -> bool:
        if update_data is None:
            raise InvalidUpdateError("Update data cannot be None")

        # Convert to OrderBookUpdate if needed
        if isinstance(update_data, OrderBookUpdate):
            update = update_data
        elif isinstance(update_data, dict):
            if 'bids' in update_data and 'asks' in update_data:
                bids = [(float(p), float(q)) for p, q in update_data['bids']]
                asks = [(float(p), float(q)) for p, q in update_data['asks']]
                seq = update_data.get('lastUpdateId', update_data.get('sequence', self.last_update_id + 1))
                update = OrderBookUpdate(
                    bids=bids, asks=asks,
                    sequence=seq,
                    timestamp=update_data.get('timestamp', datetime.now()),
                )
            elif 'b' in update_data and 'a' in update_data:
                return self._apply_websocket_delta(update_data)
            else:
                raise InvalidUpdateError("Invalid update format")
        else:
            raise InvalidUpdateError(f"Unsupported update type: {type(update_data)}")

        # Validate data
        self._validate_update(update)

        with self._lock:
            # Check sequence — prefer .sequence if it was explicitly set
            seq = update.sequence if update.sequence is not None else update.update_id
            if seq <= self.last_update_id:
                return False

            # Snapshot-replace the book
            new_bids: List[Order] = []
            new_bids_dict: Dict[float, float] = {}
            for price, qty in update.bids:
                p, q = float(price), float(qty)
                order = Order(price=p, quantity=q)
                new_bids.append(order)
                new_bids_dict[p] = q

            new_asks: List[Order] = []
            new_asks_dict: Dict[float, float] = {}
            for price, qty in update.asks:
                p, q = float(price), float(qty)
                order = Order(price=p, quantity=q)
                new_asks.append(order)
                new_asks_dict[p] = q

            # Sort
            new_bids.sort(key=lambda x: x.price, reverse=True)
            new_asks.sort(key=lambda x: x.price)

            # Enforce max_depth
            new_bids = new_bids[:self.max_depth]
            new_asks = new_asks[:self.max_depth]

            self.bids = new_bids
            self.asks = new_asks
            self._bids_dict = new_bids_dict
            self._asks_dict = new_asks_dict

            self.last_update_id = seq
            ts = update.timestamp
            self.last_update_time = ts if isinstance(ts, datetime) else datetime.fromtimestamp(ts)

            # Update stats
            self._update_count += 1
            vol = sum(float(q) for _, q in update.bids) + sum(float(q) for _, q in update.asks)
            self._total_volume_processed += vol
            depth = max(len(self.bids), len(self.asks))
            if depth > self._max_depth_reached:
                self._max_depth_reached = depth

        return True

    def _apply_websocket_delta(self, ws_data: Dict[str, Any]) -> bool:
        """Apply a Binance WebSocket delta update."""
        # FORENSIC-AUDIT: captura diff bruto COMPLETO para replay (observacional)
        # Preserva arrays b/a reais, não só lens. Ativo só se FORENSIC_CAPTURE=1.
        try:
            import os as _os
            import logging as _logging

            if _os.getenv("FORENSIC_CAPTURE", "0") == "1":
                from audit_live.hooks import on_orderbook_record as _fob2

                try:
                    _b = ws_data.get("b")
                    _a = ws_data.get("a")
                    # Deep-copy defensivo limitado (depth20 => <=40 níveis, seguro)
                    import copy as _copy

                    _b_copy = _copy.deepcopy(_b) if _b is not None else None
                    _a_copy = _copy.deepcopy(_a) if _a is not None else None
                except Exception as _fe_c:
                    _logging.warning("FORENSIC ws deepcopy falhou: %s", _fe_c, exc_info=True)
                    _b_copy = None
                    _a_copy = None
                _fob2({
                    "record_type": "WS_DEPTH_UPDATE",
                    "e": ws_data.get("e"),
                    "E": ws_data.get("E"),
                    "T": ws_data.get("T"),
                    "s": ws_data.get("s"),
                    "U": ws_data.get("U"),
                    "u": ws_data.get("u"),
                    "pu": ws_data.get("pu"),
                    "b": _b_copy,
                    "a": _a_copy,
                    "b_len": len(_b_copy) if isinstance(_b_copy, list) else None,
                    "a_len": len(_a_copy) if isinstance(_a_copy, list) else None,
                    "last_update_id_before": getattr(self, "last_update_id", None),
                })
        except Exception as _fe:
            try:
                import logging as _logging2

                _logging2.warning("FORENSIC ws delta hook falhou: %s", _fe, exc_info=True)
            except Exception:
                pass
        update_id = ws_data.get('U', ws_data.get('u', 0))
        if update_id <= self.last_update_id:
            return False

        with self._lock:
            for bid_data in ws_data.get('b', []):
                price, quantity = float(bid_data[0]), float(bid_data[1])
                if quantity == 0:
                    self._bids_dict.pop(price, None)
                    self.bids = [o for o in self.bids if o.price != price]
                else:
                    self._bids_dict[price] = quantity
                    existing = next((o for o in self.bids if o.price == price), None)
                    if existing:
                        existing.quantity = quantity
                    else:
                        self.bids.append(Order(price=price, quantity=quantity))

            for ask_data in ws_data.get('a', []):
                price, quantity = float(ask_data[0]), float(ask_data[1])
                if quantity == 0:
                    self._asks_dict.pop(price, None)
                    self.asks = [o for o in self.asks if o.price != price]
                else:
                    self._asks_dict[price] = quantity
                    existing = next((o for o in self.asks if o.price == price), None)
                    if existing:
                        existing.quantity = quantity
                    else:
                        self.asks.append(Order(price=price, quantity=quantity))

            self.bids.sort(key=lambda x: x.price, reverse=True)
            self.asks.sort(key=lambda x: x.price)
            self.bids = self.bids[:self.max_depth]
            self.asks = self.asks[:self.max_depth]
            self.last_update_id = update_id
            self.last_update_time = datetime.now()
            self._update_count += 1

        return True

    def apply_validated_delta(
        self,
        bids_delta: List[Tuple[float, float]],
        asks_delta: List[Tuple[float, float]],
        final_update_id: int,
        event_time_ms: Optional[int] = None,
    ) -> Tuple[List[Tuple[float, float]], List[Tuple[float, float]]]:
        """Aplica delta já validado pelo sincronizador L2 (Binance USD-M Futures).

        - Evita realocar objetos ``Order`` existentes: reutiliza instâncias por
          preço e só reordena o lado efetivamente alterado.
        - Aplica política de memória limitada com rastreamento explícito de
          truncamento (``_bid_depth_truncated`` / ``_ask_depth_truncated``):
          mantém margem de ``2 * max_depth`` antes de podar níveis muito
          distantes para evitar que níveis temporariamente fora do top sejam
          perdidos sem novo delta.
        """
        hard_cap = self.max_depth * 2
        ts_val = (event_time_ms / 1000.0) if (event_time_ms is not None and event_time_ms > 0) else time.time()

        with self._lock:
            bids_changed = False
            for p, q in bids_delta:
                if q == 0.0:
                    if p in self._bids_dict:
                        del self._bids_dict[p]
                        bids_changed = True
                else:
                    if self._bids_dict.get(p) != q:
                        self._bids_dict[p] = q
                        bids_changed = True

            asks_changed = False
            for p, q in asks_delta:
                if q == 0.0:
                    if p in self._asks_dict:
                        del self._asks_dict[p]
                        asks_changed = True
                else:
                    if self._asks_dict.get(p) != q:
                        self._asks_dict[p] = q
                        asks_changed = True

            if bids_changed:
                existing_bids = {o.price: o for o in self.bids}
                sorted_bids = sorted(self._bids_dict.items(), key=lambda x: x[0], reverse=True)
                if len(sorted_bids) > hard_cap:
                    pruned_bids = sorted_bids[hard_cap:]
                    max_pruned_b = max(p for p, _ in pruned_bids)
                    if self._pruned_bid_max is None or max_pruned_b > self._pruned_bid_max:
                        self._pruned_bid_max = max_pruned_b
                    for stale_p, _ in pruned_bids:
                        self._bids_dict.pop(stale_p, None)
                    sorted_bids = sorted_bids[:hard_cap]
                    self._bid_depth_truncated = True
                top_bids = sorted_bids[: self.max_depth]
                new_bids: List[Order] = []
                for p, q in top_bids:
                    ord_obj = existing_bids.get(p)
                    if ord_obj is not None:
                        ord_obj.quantity = q
                        ord_obj.timestamp = ts_val
                        new_bids.append(ord_obj)
                    else:
                        new_bids.append(Order(price=p, quantity=q, timestamp=ts_val))
                self.bids = new_bids

            if asks_changed:
                existing_asks = {o.price: o for o in self.asks}
                sorted_asks = sorted(self._asks_dict.items(), key=lambda x: x[0])
                if len(sorted_asks) > hard_cap:
                    pruned_asks = sorted_asks[hard_cap:]
                    min_pruned_a = min(p for p, _ in pruned_asks)
                    if self._pruned_ask_min is None or min_pruned_a < self._pruned_ask_min:
                        self._pruned_ask_min = min_pruned_a
                    for stale_p, _ in pruned_asks:
                        self._asks_dict.pop(stale_p, None)
                    sorted_asks = sorted_asks[:hard_cap]
                    self._ask_depth_truncated = True
                top_asks = sorted_asks[: self.max_depth]
                new_asks: List[Order] = []
                for p, q in top_asks:
                    ord_obj = existing_asks.get(p)
                    if ord_obj is not None:
                        ord_obj.quantity = q
                        ord_obj.timestamp = ts_val
                        new_asks.append(ord_obj)
                    else:
                        new_asks.append(Order(price=p, quantity=q, timestamp=ts_val))
                self.asks = new_asks

            self.last_update_id = int(final_update_id)
            if event_time_ms is not None and event_time_ms > 0:
                self.last_update_time = datetime.fromtimestamp(event_time_ms / 1000.0)
            else:
                self.last_update_time = datetime.now()
            self._update_count += 1
            depth = max(len(self.bids), len(self.asks))
            if depth > self._max_depth_reached:
                self._max_depth_reached = depth

            return (
                [(o.price, o.quantity) for o in self.bids],
                [(o.price, o.quantity) for o in self.asks],
            )

    def get_top_levels(self, depth: int = 20) -> Tuple[List[Tuple[float, float]], List[Tuple[float, float]]]:
        """Snapshot thread-safe dos top N níveis (bids desc, asks asc)."""
        n = max(1, int(depth))
        with self._lock:
            return (
                [(o.price, o.quantity) for o in self.bids[:n]],
                [(o.price, o.quantity) for o in self.asks[:n]],
            )

    def apply_snapshot_bounds(
        self,
        raw_bid_count: int,
        raw_ask_count: int,
        *,
        snapshot_limit: Optional[int] = None,
    ) -> None:
        """Registra as fronteiras de conhecimento estabelecidas pelo snapshot REST.

        - Se ``snapshot_limit`` foi informado e o lado trouxe estritamente menos
          níveis que ``snapshot_limit``, sabemos que não existiam níveis ocultos
          além do último nível retornado pela exchange naquele instante.
        - Caso contrário (modo conservador fail-closed: ``len >= snapshot_limit``
          ou ``snapshot_limit is None``), qualquer nível além do extremo do
          snapshot pode existir na exchange sem jamais ter emitido delta.
        - Se o próprio snapshot excedeu ``max_depth``, ``self.bids`` foi truncado
          em ``max_depth``; nesse caso a fronteira visível garantida também é
          limitada por ``self.bids[-1].price`` / ``self.asks[-1].price``.
        """
        with self._lock:
            self._snapshot_limit = int(snapshot_limit) if (snapshot_limit is not None and snapshot_limit > 0) else None
            self._pruned_bid_max = None
            self._pruned_ask_min = None
            self._bid_depth_truncated = False
            self._ask_depth_truncated = False

            # Se _bids_dict excedeu hard_cap no snapshot, poda e marca fronteira
            hard_cap = self.max_depth * 2
            if len(self._bids_dict) > hard_cap:
                sb = sorted(self._bids_dict.keys(), reverse=True)
                pruned_b = sb[hard_cap:]
                self._pruned_bid_max = max(pruned_b)
                for sp in pruned_b:
                    self._bids_dict.pop(sp, None)
                self._bid_depth_truncated = True

            if len(self._asks_dict) > hard_cap:
                sa = sorted(self._asks_dict.keys())
                pruned_a = sa[hard_cap:]
                self._pruned_ask_min = min(pruned_a)
                for sp in pruned_a:
                    self._asks_dict.pop(sp, None)
                self._ask_depth_truncated = True

            if (
                self._snapshot_limit is not None
                and raw_bid_count < self._snapshot_limit
                and len(self.bids) == len(self._bids_dict)
            ):
                self._snapshot_bid_floor = None
            else:
                # Fronteira inferior conhecida dos bids visíveis/retidos
                self._snapshot_bid_floor = min(self._bids_dict.keys()) if self._bids_dict else None

            if (
                self._snapshot_limit is not None
                and raw_ask_count < self._snapshot_limit
                and len(self.asks) == len(self._asks_dict)
            ):
                self._snapshot_ask_ceiling = None
            else:
                self._snapshot_ask_ceiling = max(self._asks_dict.keys()) if self._asks_dict else None

    def _is_bid_price_guaranteed_locked(self, price: float) -> bool:
        if self._snapshot_bid_floor is not None and price < self._snapshot_bid_floor:
            return False
        if self._pruned_bid_max is not None and price <= self._pruned_bid_max:
            return False
        return True

    def _is_ask_price_guaranteed_locked(self, price: float) -> bool:
        if self._snapshot_ask_ceiling is not None and price > self._snapshot_ask_ceiling:
            return False
        if self._pruned_ask_min is not None and price >= self._pruned_ask_min:
            return False
        return True

    def get_guaranteed_depth_counts(self) -> Tuple[int, int]:
        """Retorna ``(guaranteed_bid_levels, guaranteed_ask_levels)`` entre os níveis visíveis.

        Um nível visível ``self.bids[i]`` só é garantido se estiver estritamente
        acima de qualquer preço podado localmente (``> _pruned_bid_max``) e dentro
        da cobertura inicial do snapshot (``>= _snapshot_bid_floor``). Como todo
        preço desconhecido na exchange está fora dessa zona (logo estritamente
        pior que todos os níveis garantidos), ter ``g >= N`` níveis visíveis
        nessa zona prova matematicamente que nenhum nível desconhecido ou
        descartado poderia pertencer ao Top ``N``.
        """
        with self._lock:
            g_bid = 0
            for o in self.bids:
                if self._is_bid_price_guaranteed_locked(o.price):
                    g_bid += 1
                else:
                    break

            g_ask = 0
            for o in self.asks:
                if self._is_ask_price_guaranteed_locked(o.price):
                    g_ask += 1
                else:
                    break

            return g_bid, g_ask

    def _side_breach_reason_locked(self, side: str, guaranteed_count: int, required: int) -> Optional[str]:
        if guaranteed_count >= required:
            return None
        s = side.upper()
        if s == "BID":
            if not self.bids:
                return "BID_EMPTY"
            if self._pruned_bid_max is not None and (
                len(self.bids) <= guaranteed_count
                or any(o.price <= self._pruned_bid_max for o in self.bids)
                or self._bid_depth_truncated
            ):
                if self._snapshot_bid_floor is None or (
                    self._pruned_bid_max >= self._snapshot_bid_floor
                ):
                    return "BID_PRUNED_FRONTIER_BREACHED"
            if self._snapshot_bid_floor is not None:
                return "BID_SNAPSHOT_BOUNDARY_BREACHED"
            if len(self.bids) < required:
                return "BID_INSUFFICIENT_VISIBLE_LEVELS"
            return "BID_GUARANTEED_DEPTH_INSUFFICIENT"
        else:
            if not self.asks:
                return "ASK_EMPTY"
            if self._pruned_ask_min is not None and (
                len(self.asks) <= guaranteed_count
                or any(o.price >= self._pruned_ask_min for o in self.asks)
                or self._ask_depth_truncated
            ):
                if self._snapshot_ask_ceiling is None or (
                    self._pruned_ask_min <= self._snapshot_ask_ceiling
                ):
                    return "ASK_PRUNED_FRONTIER_BREACHED"
            if self._snapshot_ask_ceiling is not None:
                return "ASK_SNAPSHOT_BOUNDARY_BREACHED"
            if len(self.asks) < required:
                return "ASK_INSUFFICIENT_VISIBLE_LEVELS"
            return "ASK_GUARANTEED_DEPTH_INSUFFICIENT"

    def is_depth_guaranteed(self, levels: int) -> Tuple[bool, Optional[str]]:
        """Verifica se o Top ``levels`` é matematicamente garantido em ambos os lados."""
        req = max(1, int(levels))
        with self._lock:
            g_bid, g_ask = self.get_guaranteed_depth_counts()
            b_reason = self._side_breach_reason_locked("BID", g_bid, req)
            a_reason = self._side_breach_reason_locked("ASK", g_ask, req)
            if b_reason is None and a_reason is None:
                return True, None
            if b_reason and a_reason:
                return False, f"{b_reason};{a_reason}"
            return False, (b_reason or a_reason)

    def get_depth_validity(
        self,
        requested_depths: Tuple[int, ...] = (1, 5, 10, 20),
    ) -> Dict[str, Any]:
        """Retorna estado detalhado de validade por lado e por profundidade solicitada."""
        with self._lock:
            g_bid, g_ask = self.get_guaranteed_depth_counts()
            max_req = max(requested_depths) if requested_depths else 20
            b_max_reason = self._side_breach_reason_locked("BID", g_bid, max_req)
            a_max_reason = self._side_breach_reason_locked("ASK", g_ask, max_req)
            depths_map: Dict[str, Dict[str, Any]] = {}
            for d in sorted({max(1, int(x)) for x in requested_depths}):
                b_r = self._side_breach_reason_locked("BID", g_bid, d)
                a_r = self._side_breach_reason_locked("ASK", g_ask, d)
                valid_d = b_r is None and a_r is None
                reason_d = None if valid_d else (f"{b_r};{a_r}" if (b_r and a_r) else (b_r or a_r))
                depths_map[f"top_{d}"] = {
                    "levels": d,
                    "is_valid": valid_d,
                    "bid_valid": b_r is None,
                    "ask_valid": a_r is None,
                    "reason": reason_d,
                }
            return {
                "guaranteed_bid_levels": g_bid,
                "guaranteed_ask_levels": g_ask,
                "guaranteed_min_levels": min(g_bid, g_ask),
                "visible_bid_levels": len(self.bids),
                "visible_ask_levels": len(self.asks),
                "known_bid_dict_levels": len(self._bids_dict),
                "known_ask_dict_levels": len(self._asks_dict),
                "snapshot_limit": self._snapshot_limit,
                "snapshot_bid_floor": self._snapshot_bid_floor,
                "snapshot_ask_ceiling": self._snapshot_ask_ceiling,
                "pruned_bid_max": self._pruned_bid_max,
                "pruned_ask_min": self._pruned_ask_min,
                "sides": {
                    "bid": {
                        "guaranteed_levels": g_bid,
                        "visible_levels": len(self.bids),
                        "truncated": self._bid_depth_truncated,
                        "snapshot_boundary": self._snapshot_bid_floor,
                        "pruned_boundary": self._pruned_bid_max,
                        "status_for_max_requested": "VALID" if b_max_reason is None else "DEGRADED",
                        "reason": b_max_reason,
                    },
                    "ask": {
                        "guaranteed_levels": g_ask,
                        "visible_levels": len(self.asks),
                        "truncated": self._ask_depth_truncated,
                        "snapshot_boundary": self._snapshot_ask_ceiling,
                        "pruned_boundary": self._pruned_ask_min,
                        "status_for_max_requested": "VALID" if a_max_reason is None else "DEGRADED",
                        "reason": a_max_reason,
                    },
                },
                "depths": depths_map,
            }

    # --- Basic accessors ---

    def get_best_bid(self) -> Optional[float]:
        return self.bids[0].price if self.bids else None

    def get_best_ask(self) -> Optional[float]:
        return self.asks[0].price if self.asks else None

    def get_spread(self) -> Optional[float]:
        best_bid = self.get_best_bid()
        best_ask = self.get_best_ask()
        if best_bid is not None and best_ask is not None:
            return best_ask - best_bid
        return None

    def get_mid_price(self) -> Optional[float]:
        best_bid = self.get_best_bid()
        best_ask = self.get_best_ask()
        if best_bid is not None and best_ask is not None:
            return (best_bid + best_ask) / 2.0
        return None

    def get_spread_percentage(self) -> Optional[float]:
        spread = self.get_spread()
        mid_price = self.get_mid_price()
        if spread is not None and mid_price and mid_price > 0:
            return (spread / mid_price) * 100.0
        return None

    # --- Volume ---

    def get_imbalance(self, levels: int = 10, depth: Optional[int] = None) -> float:
        if depth is not None:
            levels = depth
        bid_volume = sum(o.quantity for o in self.bids[:levels])
        ask_volume = sum(o.quantity for o in self.asks[:levels])
        total_volume = bid_volume + ask_volume
        if total_volume == 0:
            return 0.0
        return (bid_volume - ask_volume) / total_volume

    def get_total_bid_volume(self, levels: int = 10) -> float:
        return sum(o.quantity for o in self.bids[:levels])

    def get_total_ask_volume(self, levels: int = 10) -> float:
        return sum(o.quantity for o in self.asks[:levels])

    def get_total_volume(self, side: str = 'all') -> float:
        """Get total volume for a side ('bid', 'ask', or 'all')."""
        s = side.lower()
        if s == 'bid':
            return sum(o.quantity for o in self.bids)
        elif s == 'ask':
            return sum(o.quantity for o in self.asks)
        else:
            return sum(o.quantity for o in self.bids) + sum(o.quantity for o in self.asks)

    def get_volume_at_price(self, price: float, side: str = 'bid') -> float:
        """Get volume at a specific price level for a given side."""
        s = side.lower()
        if s == 'bid':
            return self._bids_dict.get(float(price), 0.0)
        elif s == 'ask':
            return self._asks_dict.get(float(price), 0.0)
        else:
            raise KeyError(f"Invalid side: {side}. Must be 'bid' or 'ask'.")

    # --- Depth / levels ---

    def get_depth(self, side: str, levels: int = 10) -> List[Tuple[float, float]]:
        if side.lower() == 'bid':
            return [(o.price, o.quantity) for o in self.bids[:levels]]
        elif side.lower() == 'ask':
            return [(o.price, o.quantity) for o in self.asks[:levels]]
        else:
            raise ValueError("Side must be 'bid' or 'ask'")

    def get_price_levels(self, side: str, depth: int = 10) -> Any:
        """Return price/volume levels for a side.

        Returns a list of {'price': x, 'volume': y} dicts for 'bid' or 'ask',
        or a dict {'bids': [...], 'asks': [...]} for 'all'.
        """
        s = side.lower()
        if s == 'bid':
            return [{'price': o.price, 'volume': o.quantity} for o in self.bids[:depth]]
        elif s == 'ask':
            return [{'price': o.price, 'volume': o.quantity} for o in self.asks[:depth]]
        else:  # 'all'
            return {
                'bids': [{'price': o.price, 'volume': o.quantity} for o in self.bids[:depth]],
                'asks': [{'price': o.price, 'volume': o.quantity} for o in self.asks[:depth]],
            }

    def get_weighted_average_price(self, side: str, levels: int = 10, depth: Optional[int] = None) -> Optional[float]:
        """Volume-weighted average price for a side."""
        if depth is not None:
            levels = depth
        if levels == 0:
            return None
        orders = self.bids[:levels] if side.lower() == 'bid' else self.asks[:levels]
        total_volume = sum(o.quantity for o in orders)
        if total_volume == 0:
            return None
        return sum(o.price * o.quantity for o in orders) / total_volume

    # --- Market impact ---

    def get_market_impact(self, side: str, quantity: float = 0.0, size: Optional[float] = None) -> Dict[str, Any]:
        """Calculate market impact. Returns impact_price, slippage, filled_size, etc."""
        if size is not None:
            quantity = size

        if quantity <= 0:
            ref_price = self.get_best_ask() if side.lower() == 'buy' else self.get_best_bid()
            return {
                'impact_price': None,
                'slippage': 0.0,
                'filled_size': 0,
                'remaining_size': quantity,
                'estimated_cost': 0.0,
                'levels_used': 0,
                'quantity_requested': quantity,
                'quantity_filled': 0,
                'total_cost': 0.0,
                'average_price': None,
            }

        s = side.lower()
        if s not in ['buy', 'sell']:
            raise ValueError("Side must be 'buy' or 'sell'")

        orders = self.asks if s == 'buy' else self.bids
        if not orders:
            return {
                'impact_price': None,
                'slippage': 0.0,
                'filled_size': 0,
                'remaining_size': quantity,
                'estimated_cost': 0.0,
                'levels_used': 0,
                'quantity_requested': quantity,
                'quantity_filled': 0,
                'total_cost': 0.0,
                'average_price': None,
            }

        best_price = orders[0].price
        remaining = quantity
        total_cost = 0.0
        levels_used = 0

        for order in orders:
            if remaining <= 0:
                break
            fill = min(order.quantity, remaining)
            total_cost += order.price * fill
            remaining -= fill
            levels_used += 1

        filled = quantity - remaining
        avg_price = total_cost / filled if filled > 0 else None
        slippage = (avg_price - best_price) if avg_price is not None and s == 'buy' else \
                   (best_price - avg_price) if avg_price is not None else 0.0

        return {
            'impact_price': avg_price,
            'slippage': max(0.0, slippage) if slippage is not None else 0.0,
            'filled_size': filled,
            'remaining_size': remaining,
            'estimated_cost': total_cost,
            'levels_used': levels_used,
            'quantity_requested': quantity,
            'quantity_filled': filled,
            'total_cost': total_cost,
            'average_price': avg_price,
        }

    # --- Order simulation ---

    def simulate_order(self, order_type: str = 'market', side: str = 'buy',
                       size: float = 0.0, price: Optional[float] = None,
                       quantity: float = 0.0) -> Dict[str, Any]:
        """Simulate order execution. Modifies the book for market orders."""
        qty = size if size else quantity

        if qty <= 0:
            return {'success': False, 'error': 'Size must be positive',
                    'order_type': order_type, 'side': side,
                    'filled_size': 0, 'remaining_size': qty, 'slippage': 0.0}

        s = side.lower()
        ot = order_type.lower()

        if ot not in ('market', 'limit'):
            return {'success': False, 'error': f'Invalid order type: {order_type}',
                    'order_type': order_type, 'side': side,
                    'filled_size': 0, 'remaining_size': qty, 'slippage': 0.0}

        if ot == 'market':
            return self._execute_market_order(side=s, size=qty)
        else:  # limit
            return self._execute_limit_order(side=s, size=qty, limit_price=price)

    def _execute_market_order(self, side: str, size: float) -> Dict[str, Any]:
        """Execute a market order, modifying the book."""
        orders = self.asks if side == 'buy' else self.bids
        order_dict = self._asks_dict if side == 'buy' else self._bids_dict

        if not orders:
            return {'success': False, 'error': 'No liquidity', 'order_type': 'market',
                    'side': side, 'filled_size': 0, 'remaining_size': size, 'slippage': 0.0}

        best_price = orders[0].price
        remaining = size
        total_cost = 0.0
        levels_used = 0
        to_remove = []

        for order in list(orders):
            if remaining <= 0:
                break
            fill = min(order.quantity, remaining)
            total_cost += order.price * fill
            remaining -= fill
            levels_used += 1
            order.quantity -= fill
            order_dict[order.price] = order.quantity
            if order.quantity <= 0:
                to_remove.append(order.price)

        # Remove depleted levels from book
        for p in to_remove:
            order_dict.pop(p, None)
        if side == 'buy':
            self.asks = [o for o in self.asks if o.quantity > 0]
        else:
            self.bids = [o for o in self.bids if o.quantity > 0]

        filled = size - remaining
        avg_price = total_cost / filled if filled > 0 else None
        slippage = max(0.0, avg_price - best_price) if avg_price and side == 'buy' else \
                   max(0.0, best_price - avg_price) if avg_price else 0.0

        return {
            'success': True,
            'order_type': 'market',
            'side': side,
            'filled_size': filled,
            'remaining_size': remaining,
            'estimated_cost': total_cost,
            'impact_price': avg_price,
            'slippage': slippage,
            'levels_used': levels_used,
        }

    def _execute_limit_order(self, side: str, size: float, limit_price: Optional[float]) -> Dict[str, Any]:
        """Execute a limit order."""
        if limit_price is None:
            return {'success': False, 'error': 'Limit price required',
                    'order_type': 'limit', 'side': side, 'filled_size': 0,
                    'remaining_size': size, 'slippage': 0.0}

        if side == 'buy':
            best_ask = self.get_best_ask()
            if best_ask is None or limit_price < best_ask:
                return {'success': False, 'error': 'Limit price below best ask',
                        'order_type': 'limit', 'side': side, 'filled_size': 0,
                        'remaining_size': size, 'slippage': 0.0}
            # Can fill immediately
            result = self._execute_market_order(side='buy', size=size)
            result['order_type'] = 'limit'
            return result
        else:
            best_bid = self.get_best_bid()
            if best_bid is None or limit_price > best_bid:
                return {'success': False, 'error': 'Limit price above best bid',
                        'order_type': 'limit', 'side': side, 'filled_size': 0,
                        'remaining_size': size, 'slippage': 0.0}
            result = self._execute_market_order(side='sell', size=size)
            result['order_type'] = 'limit'
            return result

    # --- Liquidity profile ---

    def get_liquidity_profile(self, price_range_percent: float = 0.02) -> Dict[str, Any]:
        """Get liquidity distribution within a price range around mid price."""
        mid = self.get_mid_price()
        if mid is None:
            return {}

        low = mid * (1 - price_range_percent)
        high = mid * (1 + price_range_percent)

        bid_liq = sum(o.quantity * o.price for o in self.bids if o.price >= low)
        ask_liq = sum(o.quantity * o.price for o in self.asks if o.price <= high)
        total = bid_liq + ask_liq

        return {
            'bid_liquidity': bid_liq,
            'ask_liquidity': ask_liq,
            'total_liquidity': total,
            'liquidity_ratio': bid_liq / ask_liq if ask_liq > 0 else 0.0,
            'price_range': {'min': low, 'max': high, 'center': mid},
        }

    # --- Statistics ---

    def get_statistics(self) -> Dict[str, Any]:
        """Get comprehensive order book statistics."""
        now = datetime.now()
        age = (now - self._start_time).total_seconds()
        return {
            'symbol': self.symbol,
            'update_count': self._update_count,
            'total_volume_processed': self._total_volume_processed,
            'max_depth_reached': self._max_depth_reached,
            'current_depth': max(len(self.bids), len(self.asks)),
            'bid_levels': len(self.bids),
            'ask_levels': len(self.asks),
            'best_bid': self.get_best_bid(),
            'best_ask': self.get_best_ask(),
            'spread': self.get_spread(),
            'mid_price': self.get_mid_price(),
            'imbalance': self.get_imbalance(),
            'last_update_id': self.last_update_id,
            'age_seconds': age,
            'updates_per_second': self._update_count / age if age > 0 else 0.0,
            'last_update_duration': self._last_update_duration,
            'error_count': self._error_count,
        }

    # --- Snapshot ---

    def create_snapshot(self) -> 'OrderBookSnapshot':
        """Create an OrderBookSnapshot from current state."""
        spread = self.get_spread()
        mid = self.get_mid_price()
        return OrderBookSnapshot(
            symbol=self.symbol,
            last_update_id=self.last_update_id,
            sequence=self.last_update_id,
            bids=[(o.price, o.quantity) for o in self.bids],
            asks=[(o.price, o.quantity) for o in self.asks],
            timestamp=self.last_update_time,
            spread=spread,
            mid_price=mid,
        )

    def get_orderbook_snapshot(self) -> Dict[str, Any]:
        """Get complete order book snapshot as dict."""
        return {
            'symbol': self.symbol,
            'lastUpdateId': self.last_update_id,
            'bids': [[o.price, o.quantity] for o in self.bids],
            'asks': [[o.price, o.quantity] for o in self.asks],
            'timestamp': self.last_update_time,
        }

    # --- Reset / clear ---

    def clear(self) -> None:
        """Clear the order book."""
        with self._lock:
            self.bids = []
            self.asks = []
            self._bids_dict = {}
            self._asks_dict = {}
            self._bid_depth_truncated = False
            self._ask_depth_truncated = False
            self._snapshot_limit = None
            self._snapshot_bid_floor = None
            self._snapshot_ask_ceiling = None
            self._pruned_bid_max = None
            self._pruned_ask_min = None
            self.last_update_id = 0
            self.last_update_time = datetime.now()

    def reset(self) -> None:
        """Alias for clear()."""
        self.clear()

    # --- Validity ---

    def is_valid(self) -> bool:
        if self.bids:
            # Bids devem estar ordenados de forma decrescente (melhor bid primeiro)
            if any(self.bids[i].price > self.bids[i-1].price for i in range(1, len(self.bids))):
                return False
        if self.asks:
            # Asks devem estar ordenados de forma crescente (melhor ask primeiro)
            if any(self.asks[i].price < self.asks[i-1].price for i in range(1, len(self.asks))):
                return False
        best_bid = self.get_best_bid()
        best_ask = self.get_best_ask()
        if best_bid is not None and best_ask is not None and best_ask <= best_bid:
            return False
        for order in self.bids + self.asks:
            if not (math.isfinite(order.price) and math.isfinite(order.quantity)):
                return False
            if order.price <= 0 or order.quantity < 0:
                return False
        return True

    # --- Helper methods (used by other tests) ---

    def _to_float_list(self, price_quantity_pairs):
        result = []
        for price_str, qty_str in price_quantity_pairs:
            try:
                price = float(price_str)
                qty = float(qty_str)
                if price > 0 and qty > 0:
                    result.append((price, qty))
            except (ValueError, TypeError):
                continue
        return result

    def _sum_depth_usd(self, levels: List[Tuple[float, float]]) -> float:
        return sum(price * qty for price, qty in levels)

    def __len__(self) -> int:
        return len(self.bids) + len(self.asks)

    def __str__(self) -> str:
        best_bid = self.get_best_bid()
        best_ask = self.get_best_ask()
        spread = self.get_spread()
        return (f"OrderBook({self.symbol}): "
                f"Bid={best_bid}, Ask={best_ask}, "
                f"Spread={spread}, Orders={len(self)}")

    def __repr__(self) -> str:
        return self.__str__()
