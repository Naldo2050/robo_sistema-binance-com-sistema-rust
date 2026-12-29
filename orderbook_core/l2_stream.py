# orderbook_core/l2_stream.py
# -*- coding: utf-8 -*-
"""
Conector contínuo Binance USD-M Futures Diff Depth WebSocket + Snapshot REST.

Integra ``OrderBook`` + ``OrderBookSyncManager`` sem duplicar a conexão ou o
processamento de ``aggTrade`` existente no orquestrador.

Fluxo:
1. Conecta em ``wss://fstream.binance.com/ws/<symbol>@depth@100ms``.
2. Inicia ``sync_manager.start_buffering()`` e bufferiza deltas recebidos.
3. Busca snapshot REST em ``https://fapi.binance.com/fapi/v1/depth?symbol=...&limit=...``.
4. Chama ``sync_manager.apply_snapshot(snapshot)``.
5. Em caso de gap ou desconexão, executa resync automático com backoff exponencial.
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Any, Callable, Dict, Optional

import aiohttp

from .l2_sync import OrderBookSyncManager, SyncState
from .orderbook import OrderBook

logger = logging.getLogger(__name__)

DEFAULT_FUTURES_WS_BASE = "wss://fstream.binance.com/ws"
DEFAULT_FUTURES_REST_DEPTH = "https://fapi.binance.com/fapi/v1/depth"


class BinanceFuturesL2Stream:
    """Gerenciador assíncrono de stream L2 contínuo para Binance USD-M Futures."""

    def __init__(
        self,
        symbol: str,
        orderbook: Optional[OrderBook] = None,
        sync_manager: Optional[OrderBookSyncManager] = None,
        *,
        update_speed: str = "100ms",
        snapshot_limit: int = 1000,
        ws_base_url: str = DEFAULT_FUTURES_WS_BASE,
        rest_depth_url: str = DEFAULT_FUTURES_REST_DEPTH,
        reconnect_initial_delay: float = 1.0,
        reconnect_max_delay: float = 30.0,
        request_timeout: float = 10.0,
        on_synchronized_update: Optional[Callable[..., Any]] = None,
    ) -> None:
        self.symbol = symbol.upper()
        self.update_speed = update_speed
        self.snapshot_limit = int(snapshot_limit)
        self.ws_base_url = ws_base_url.rstrip("/")
        self.rest_depth_url = rest_depth_url
        self.reconnect_initial_delay = float(reconnect_initial_delay)
        self.reconnect_max_delay = float(reconnect_max_delay)
        self.request_timeout = float(request_timeout)

        self.orderbook = orderbook or OrderBook(symbol=self.symbol, max_depth=max(100, snapshot_limit))
        self.sync_manager = sync_manager or OrderBookSyncManager(
            self.orderbook,
            on_synchronized_update=on_synchronized_update,
        )

        self._should_stop = False
        self._resync_event: Optional[asyncio.Event] = None
        self._session: Optional[aiohttp.ClientSession] = None
        self._ws: Optional[aiohttp.ClientWebSocketResponse] = None

    @property
    def stream_url(self) -> str:
        suffix = f"@{self.update_speed}" if self.update_speed else ""
        return f"{self.ws_base_url}/{self.symbol.lower()}@depth{suffix}"

    @property
    def snapshot_url(self) -> str:
        return f"{self.rest_depth_url}?symbol={self.symbol}&limit={self.snapshot_limit}"

    def request_stop(self) -> None:
        self._should_stop = True

    def request_resync(self) -> None:
        if self._resync_event is not None:
            self._resync_event.set()

    async def fetch_snapshot(self, session: aiohttp.ClientSession) -> Optional[Dict[str, Any]]:
        """Busca snapshot REST oficial USD-M Futures."""
        try:
            async with session.get(
                self.snapshot_url,
                timeout=aiohttp.ClientTimeout(total=self.request_timeout),
            ) as resp:
                if resp.status != 200:
                    logger.warning(
                        "L2Stream [%s] HTTP %s ao buscar snapshot REST",
                        self.symbol,
                        resp.status,
                    )
                    return None
                data = await resp.json()
                return data if isinstance(data, dict) else None
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("L2Stream [%s] falha ao buscar snapshot REST: %s", self.symbol, exc)
            return None

    async def _resync_once(self, session: aiohttp.ClientSession) -> bool:
        """Executa tentativa única de resincronização com snapshot REST e época."""
        if self.sync_manager.state not in (SyncState.BUFFERING, SyncState.RESYNCING):
            self.sync_manager.start_buffering()
        epoch = self.sync_manager.sync_epoch
        snapshot = await self.fetch_snapshot(session)
        if snapshot is None:
            return False
        return self.sync_manager.apply_snapshot(
            snapshot,
            expected_epoch=epoch,
            snapshot_limit=self.snapshot_limit,
        )

    async def _resync_with_backoff(
        self,
        session: aiohttp.ClientSession,
        *,
        initial_delay: float = 0.5,
        max_delay: float = 15.0,
        max_attempts: int = 10,
    ) -> bool:
        """Tenta resincronizar com backoff exponencial sem depender de nova desconexão."""
        delay = max(0.05, float(initial_delay))
        for attempt in range(1, max(1, int(max_attempts)) + 1):
            if self._should_stop:
                return False
            ok = await self._resync_once(session)
            if ok:
                return True
            if self._should_stop:
                return False
            logger.warning(
                "L2Stream [%s] resync falhou (%d/%d); retry em %.2fs",
                self.symbol,
                attempt,
                max_attempts,
                delay,
            )
            await asyncio.sleep(delay)
            delay = min(max_delay, delay * 1.5)
        return False

    async def run(self, session: Optional[aiohttp.ClientSession] = None) -> None:
        """Loop principal contínuo com reconexão e resync automático."""
        self._should_stop = False
        self._resync_event = asyncio.Event()
        delay = self.reconnect_initial_delay

        own_session = session is None
        active_session = session
        if own_session:
            active_session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=self.request_timeout)
            )
        self._session = active_session

        try:
            while not self._should_stop:
                try:
                    self.sync_manager.start_buffering()
                    async with active_session.ws_connect(
                        self.stream_url,
                        heartbeat=20,
                        autoping=True,
                        timeout=self.request_timeout,
                    ) as ws:
                        self._ws = ws
                        delay = self.reconnect_initial_delay
                        logger.info("L2Stream [%s] conectado: %s", self.symbol, self.stream_url)

                        # Dispara resync com backoff em paralelo após abrir o stream para bufferizar deltas
                        resync_task = asyncio.create_task(self._resync_with_backoff(active_session))

                        async for msg in ws:
                            if self._should_stop:
                                break
                            if msg.type == aiohttp.WSMsgType.TEXT:
                                try:
                                    payload = json.loads(msg.data)
                                except Exception:
                                    continue
                                accepted = self.sync_manager.on_depth_update(payload)
                                if not accepted and self.sync_manager.needs_resync:
                                    self._resync_event.set()
                            elif msg.type in (aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSED):
                                break

                            if (
                                self._resync_event.is_set()
                                or self.sync_manager.needs_resync
                                or self.sync_manager.needs_depth_refresh
                            ) and resync_task.done():
                                self._resync_event.clear()
                                if self.sync_manager.needs_depth_refresh and not self.sync_manager.needs_resync:
                                    self.sync_manager.mark_depth_refresh_started()
                                resync_task = asyncio.create_task(self._resync_with_backoff(active_session))

                        if not resync_task.done():
                            resync_task.cancel()
                            try:
                                await resync_task
                            except asyncio.CancelledError:
                                pass

                except asyncio.CancelledError:
                    break
                except Exception as exc:
                    self.sync_manager.on_disconnect(str(exc))
                    logger.warning("L2Stream [%s] erro no loop WS: %s", self.symbol, exc)

                if self._should_stop:
                    break

                self.sync_manager.on_reconnect()
                await asyncio.sleep(delay)
                delay = min(self.reconnect_max_delay, delay * 1.5)
        finally:
            self._ws = None
            if own_session and active_session and not active_session.closed:
                await active_session.close()
            self._session = None

    async def stop(self) -> None:
        self._should_stop = True
        if self._ws is not None and not self._ws.closed:
            await self._ws.close()
        if self._session is not None and not self._session.closed:
            await self._session.close()
