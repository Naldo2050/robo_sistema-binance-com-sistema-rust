# context_collector.py v3.1.0 - ASYNC MIGRATION
"""
Context Collector com migração para assíncrono.
Mantém interface síncrona externa, mas usa asyncio internamente.

🔹 MIGRAÇÃO v3.1.0:
   ✅ Interface pública síncrona mantida
   ✅ Internamente assíncrono com aiohttp + yfinance
   ✅ Loop dedicado em thread separada
   ✅ Compatibilidade com chaves v2.1.0
"""

import asyncio
import aiohttp
import yfinance as yf
import pandas as pd
import logging
import math
import threading
import os
import random
import time
import numpy as np
from concurrent.futures import ThreadPoolExecutor
from typing import Tuple, Optional, Dict, Any
from datetime import datetime, timedelta

# Importações de config com try/except para resolver erros do Pylance
try:
    from config import (
        CONTEXT_TIMEFRAMES, CONTEXT_EMA_PERIOD, CONTEXT_ATR_PERIOD,
        CONTEXT_UPDATE_INTERVAL_SECONDS, INTERMARKET_SYMBOLS, DERIVATIVES_SYMBOLS,
        VP_NUM_DAYS_HISTORY, VP_VALUE_AREA_PERCENT, LIQUIDATION_MAP_DEPTH,
        EXTERNAL_MARKETS
    )
except (ImportError, AttributeError):
    # Fallbacks para constantes do Context Collector
    CONTEXT_TIMEFRAMES = ["15m", "1h", "4h", "1d"]
    CONTEXT_EMA_PERIOD = 21
    CONTEXT_ATR_PERIOD = 14
    CONTEXT_UPDATE_INTERVAL_SECONDS = 300
    INTERMARKET_SYMBOLS = ["BTCUSDT", "ETHUSDT"]
    DERIVATIVES_SYMBOLS = ["BTCUSDT", "ETHUSDT"]
    VP_NUM_DAYS_HISTORY = 30
    VP_VALUE_AREA_PERCENT = 0.7
    LIQUIDATION_MAP_DEPTH = 500.0
    EXTERNAL_MARKETS = {
        "SP500": "^GSPC",
        "DXY": "DX-Y.NYB",
        "NASDAQ": "^IXIC",
        "TNX": "^TNX",
        "GOLD": "GC=F",
        "WTI": "CL=F",
    }
    ENABLE_ONCHAIN = False
    ONCHAIN_PROVIDERS = []
    STABLECOIN_FLOW_TRACKING = False

# [SUPPORT_RESISTANCE] Importa cálculo de Pivots
from support_resistance import daily_pivot, weekly_pivot, monthly_pivot

# Configurações opcionais - com try/except para compatibilidade com Pylance
try:
    from config import ENABLE_ALPHAVANTAGE
except (ImportError, AttributeError):
    ENABLE_ALPHAVANTAGE = True

try:
    from config import (
        CORRELATION_LOOKBACK,
        VOLATILITY_PERCENTILES,
        ADX_PERIOD,
        RSI_PERIODS,
        MACD_FAST_PERIOD,
        MACD_SLOW_PERIOD,
        MACD_SIGNAL_PERIOD,
    )
except (ImportError, AttributeError):
    CORRELATION_LOOKBACK = 50
    VOLATILITY_PERCENTILES = (0.35, 0.65)
    ADX_PERIOD = 14
    RSI_PERIODS = {"short": 14, "long": 21}
    MACD_FAST_PERIOD = 12
    MACD_SLOW_PERIOD = 26
    MACD_SIGNAL_PERIOD = 9

from market_analysis.historical_profiler import HistoricalVolumeProfiler
from monitoring.time_manager import TimeManager
from fetchers.fred_fetcher import FREDFetcher
from common.json_safe import sanitize_json_safe
# Fetchers reais (on-chain e funding agregado)
try:
    from fetchers.onchain_fetcher import OnchainFetcher
    _ONCHAIN_FETCHER_AVAILABLE = True
except ImportError:
    _ONCHAIN_FETCHER_AVAILABLE = False

try:
    from fetchers.funding_aggregator import FundingAggregator
    _FUNDING_AGG_AVAILABLE = True
except ImportError:
    _FUNDING_AGG_AVAILABLE = False

try:
    from fetchers.binance_positioning_fetcher import BinancePositioningFetcher
    _POSITIONING_FETCHER_AVAILABLE = True
except ImportError:
    _POSITIONING_FETCHER_AVAILABLE = False

# Mapeamento de tickers para yFinance
TICKER_MAPPING = {
    'BTC': 'BTC-USD',
    'DXY': 'DX-Y.NYB',      # US Dollar Index real (não ETF proxy)
    'NASDAQ': '^IXIC',      # NASDAQ Composite Index real (não QQQ ETF)
    'SP500': '^GSPC',       # S&P 500 Index real (não SPY ETF)
    'TNX': '^TNX',
    'GOLD': 'GC=F',
    'XAUUSD': 'GC=F',
    'CL': 'CL=F',
    'WTI': 'CL=F',
    'VIX': '^VIX',
}

# Configurações para yFinance
YFINANCE_CONFIG: Dict[str, Any] = {
    'timeout': 15,  # 🆕 Aumentado de 10 para 15
    'retries': 2,   # 🆕 Reduzido de 3 para 2 (já tem lock)
    'interval': '1d'
}
YFINANCE_RETRIES: int = int(YFINANCE_CONFIG['retries'])
YFINANCE_INTERVAL: str = str(YFINANCE_CONFIG['interval'])

logger = logging.getLogger("ContextCollector")


class ContextCollector:
    """
    Coletor de contexto macro assíncrono internamente, síncrono externamente.
    
    🆕 v3.1.0:
       - Assíncrono com aiohttp/yfinance
       - Thread dedicada para event loop
       - Interface compatível v2.1.0
    """

    def __init__(self, symbol):
        self.symbol = symbol
        self.timeframes = CONTEXT_TIMEFRAMES
        self.ema_period = CONTEXT_EMA_PERIOD
        self.atr_period = CONTEXT_ATR_PERIOD
        self.update_interval = CONTEXT_UPDATE_INTERVAL_SECONDS
        self.intermarket_symbols = INTERMARKET_SYMBOLS
        self.derivatives_symbols = DERIVATIVES_SYMBOLS
         
        # Endpoints Binance
        self.klines_api_url = "https://fapi.binance.com/fapi/v1/klines"
        self.funding_api_url = "https://fapi.binance.com/fapi/v1/fundingRate"
        self.open_interest_api_url = "https://fapi.binance.com/fapi/v1/openInterest"
        self.long_short_ratio_api_url = "https://fapi.binance.com/futures/data/globalLongShortAccountRatio"
        self.liquidations_api_url = "https://fapi.binance.com/fapi/v1/allForceOrders"
        self.mark_price_api_url = "https://fapi.binance.com/fapi/v1/premiumIndex"
         
        # Volume Profile
        self.historical_profiler = HistoricalVolumeProfiler(
            symbol=self.symbol,
            num_days=VP_NUM_DAYS_HISTORY,
            value_area_percent=VP_VALUE_AREA_PERCENT
        )
         
        self._context_data = {}
        self.time_manager = TimeManager()
         
        # Cache simples
        self._api_cache = {}
        self._cache_ttl = 300  # s (era 60s — reduz chamadas yFinance em 5x)
         
        # Alpha Vantage (fail-closed: sem env var, a feature é desabilitada;
        # nunca usar chave default embutida no código)
        self.alpha_vantage_api_key = os.getenv("ALPHAVANTAGE_API_KEY")
        self.alpha_vantage_url = "https://www.alphavantage.co/query"

        # 🆕 VALIDAÇÃO DE API KEY
        if ENABLE_ALPHAVANTAGE:
            if not self.alpha_vantage_api_key or self.alpha_vantage_api_key == "demo":
                logger.warning("⚠️ Alpha Vantage sem API key válida (ALPHAVANTAGE_API_KEY ausente/demo) — feature DESABILITADA (fail-closed).")
         
        # Fetchers reais de on-chain, funding agregado e positioning institucional
        self._onchain_fetcher = OnchainFetcher() if _ONCHAIN_FETCHER_AVAILABLE else None
        self._funding_aggregator = FundingAggregator() if _FUNDING_AGG_AVAILABLE else None
        self._positioning_fetcher = BinancePositioningFetcher() if _POSITIONING_FETCHER_AVAILABLE else None

        # Fallbacks
        self._dxy_cache: Optional[Dict[str, Any]] = None
        self._dxy_cache_time: float = 0.0
        self._dxy_candidates = ["DXY"]
        self._fallback_map = {
            "S&P500": ["GSPC", "SPY"],
            "NASDAQ": ["IXIC", "QQQ"],
            "UST10Y": ["TNX", "TYX", "FVX"],
            "GOLD": ["GC", "XAUUSD"],
            "WTI": ["CL", "BZ"],
        }
         
        # Async internals
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._thread = None
        self._update_task = None
        
        # Thread pool executor for blocking operations
        self._executor = ThreadPoolExecutor(max_workers=3)
        
        # FRED API (fallback para dados econômicos)
        self.fred_fetcher = FREDFetcher()
        
        # 🆕 Lock para yFinance (adicionar após self._executor)
        self._yfinance_lock = None  # Será criado na primeira chamada async
        
        logger.info(
            "✅ ContextCollector inicializado | Symbol: %s | Alpha Vantage: %s",
            symbol, "ENABLED" if ENABLE_ALPHAVANTAGE else "DISABLED"
        )

    # ---------- Helpers Alpha Vantage (async) ----------
    
    async def _build_retrying_session(self) -> aiohttp.ClientSession:
        headers = {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/124.0.0.0 Safari/537.36"
            )
        }
        # FIX P1: TCPConnector contorna bug do DNSResolverManager no aiohttp 3.9.x
        connector = aiohttp.TCPConnector(
            force_close=True,
            enable_cleanup_closed=True,
            limit=10,
            ttl_dns_cache=300,
        )
        # Não armazenar em self._session aqui para não sobrescrever em múltiplas tasks
        session = aiohttp.ClientSession(headers=headers, connector=connector)
        return session

    async def _yfinance_history(self, symbol: str, period: str = "90d", interval: str = "1d") -> pd.DataFrame:
        """Busca dados históricos do yFinance com retry e proteção contra concorrência."""
        ticker = TICKER_MAPPING.get(symbol, symbol)
        logger.info(f"🔍 Buscando dados yFinance para {symbol} (ticker: {ticker})")

        # Garantir que o lock existe e pertence ao event loop correto
        if self._yfinance_lock is None:
            self._yfinance_lock = asyncio.Lock()

        async with self._yfinance_lock:
            def _sync_fetch():
                """Função síncrona para buscar dados do yfinance."""
                try:
                    import time
                    time.sleep(0.5)  # Rate limiting

                    ticker_obj = yf.Ticker(ticker)

                    # 🆕 Tentar múltiplos métodos
                    df = None

                    # Método 1: history() com raise_errors=False para yfinance 1.0
                    try:
                        from concurrent.futures import ThreadPoolExecutor, TimeoutError as FTE
                        def _yf_hist():
                            return ticker_obj.history(
                                period=period,
                                interval=interval,
                                raise_errors=False
                            )
                        # Hard timeout - yfinance timeout param nao funciona no v1.0
                        with ThreadPoolExecutor(max_workers=1) as ex:
                            fut = ex.submit(_yf_hist)
                            try:
                                df = fut.result(timeout=15)
                            except FTE:
                                logger.warning(f"⏰ Timeout (15s) ao buscar {ticker}")
                                df = None
                    except Exception as e:
                        logger.debug(f"history() falhou para {ticker}: {e}")

                    # NOTA: yf.download() removido - bugado no yfinance 1.0 para
                    # tickers com caracteres especiais (DX-Y.NYB, ^GSPC, etc.)
                    # Causa "'NoneType' object is not subscriptable"

                    # Verificar formato
                    if df is not None and not df.empty:
                        logger.debug(f"Colunas retornadas para {ticker}: {df.columns.tolist()}")

                        # Normalizar nomes de colunas
                        df.columns = [col.lower() if isinstance(col, str) else col for col in df.columns]

                        # Se tem MultiIndex, pegar o primeiro nível
                        if isinstance(df.columns, pd.MultiIndex):
                            df.columns = df.columns.get_level_values(0)

                        return df

                    return pd.DataFrame()

                except Exception as e:
                    logger.debug(f"_sync_fetch erro para {ticker}: {e}")
                    return pd.DataFrame()

            for attempt in range(YFINANCE_RETRIES):
                try:
                    loop = asyncio.get_running_loop()
                    df = await loop.run_in_executor(self._executor, _sync_fetch)

                    if df is not None and not df.empty:
                        # 🆕 Verificar múltiplas variações de 'close'
                        close_col = None
                        for col in ['close', 'Close', 'adj close', 'Adj Close']:
                            if col in df.columns:
                                close_col = col
                                break

                        if close_col:
                            df = df.rename(columns={close_col: 'close'})
                            result_df = df[['close']].dropna()

                            if len(result_df) >= 1:
                                logger.debug(f"✅ Dados yFinance obtidos para {symbol}: {len(result_df)} pontos")
                                return result_df
                            else:
                                logger.warning(f"⚠️ Dados insuficientes yFinance para {symbol}: {len(result_df)} pontos")
                        else:
                            logger.warning(f"⚠️ Coluna 'close' não encontrada para {symbol}. Colunas: {df.columns.tolist()}")
                    else:
                        logger.warning(f"⚠️ DataFrame vazio para {symbol} (ticker: {ticker})")

                except Exception as e:
                    logger.warning(f"⚠️ Erro yFinance para {symbol} (tentativa {attempt+1}): {e}")

                if attempt < YFINANCE_RETRIES - 1:
                    await asyncio.sleep(3)

            logger.error(f"❌ Falha total yFinance para {symbol} após {YFINANCE_RETRIES} tentativas")
            return pd.DataFrame()

    async def _alpha_vantage_history(self, session: aiohttp.ClientSession, symbol: str, function: str = "ECONOMIC_INDICATORS", interval: str = "1min"):
        """Wrapper resiliente para Alpha Vantage com retry (async)."""
        if not self.alpha_vantage_api_key:
            logger.warning("⚠️ Alpha Vantage desabilitado (sem API key) — retornando vazio (fail-closed).")
            return pd.DataFrame()
        logger.info(f"🔍 Tentando buscar dados Alpha Vantage para {symbol} com função {function}")
        try_count = 2
        for i in range(try_count):
            try:
                params = {
                    "function": function,
                    "symbol": symbol,
                    "apikey": self.alpha_vantage_api_key
                }
                if function == "TIME_SERIES_INTRADAY":
                    params["interval"] = interval
                elif function == "TIME_SERIES_DAILY":
                    params["outputsize"] = "compact"
                elif function == "ECONOMIC_INDICATORS":
                    pass
                elif function == "FX_DAILY":
                    params["from_symbol"] = symbol.split("/")[0]
                    params["to_symbol"] = symbol.split("/")[1]

                async with session.get(self.alpha_vantage_url, params=params, timeout=aiohttp.ClientTimeout(total=10)) as res:
                    if res.status == 200:
                        data = await res.json()
                        if "Error Message" in data:
                            logger.warning(f"❌ Alpha Vantage erro para {symbol} (função {function}): {data['Error Message']}")
                            return pd.DataFrame()
                        if "Time Series (1min)" in data:
                            df = pd.DataFrame(data["Time Series (1min)"]).T
                            df.index = pd.to_datetime(df.index)
                            df.columns = ["open", "high", "low", "close", "volume"]
                            df = df.astype(float)
                            logger.info(f"✅ Dados Alpha Vantage obtidos para {symbol} (1min)")
                            return df
                        elif "Time Series (Daily)" in data:
                            df = pd.DataFrame(data["Time Series (Daily)"]).T
                            df.index = pd.to_datetime(df.index)
                            df.columns = ["open", "high", "low", "close", "volume"]
                            df = df.astype(float)
                            logger.info(f"✅ Dados Alpha Vantage obtidos para {symbol} (Daily)")
                            return df
                        elif "Time Series (Monthly)" in data:
                            df = pd.DataFrame(data["Time Series (Monthly)"]).T
                            df.index = pd.to_datetime(df.index)
                            df.columns = ["open", "high", "low", "close", "volume"]
                            df = df.astype(float)
                            logger.info(f"✅ Dados Alpha Vantage obtidos para {symbol} (Monthly)")
                            return df
                        elif "Data" in data:
                            df = pd.DataFrame(data["Data"]).T
                            df.index = pd.to_datetime(df.index)
                            df.columns = ["value"]
                            df = df.astype(float)
                            logger.info(f"✅ Dados Alpha Vantage obtidos para {symbol} (Data)")
                            return df
                        elif "Time Series FX (Daily)" in data:
                            df = pd.DataFrame(data["Time Series FX (Daily)"]).T
                            df.index = pd.to_datetime(df.index)
                            df.columns = ["open", "high", "low", "close"]
                            df = df.astype(float)
                            logger.info(f"✅ Dados Alpha Vantage obtidos para {symbol} (FX Daily)")
                            return df
                        else:
                            logger.warning(f"⚠️ Resposta Alpha Vantage inesperada para {symbol} (função {function}): {str(data)[:160]}")
                            return pd.DataFrame()
                    else:
                        logger.warning(f"⚠️ Alpha Vantage status {res.status} para {symbol} (função {function}): {(await res.text())[:160]}")
            except Exception as e:
                logger.warning(f"⚠️ Alpha Vantage erro para {symbol} (função {function}, tentativa {i+1}/{try_count}): {e}")

            if i < try_count - 1:
                await asyncio.sleep(0.6 + random.uniform(0, 0.5))
        logger.error(f"❌ Falha total em obter dados Alpha Vantage para {symbol} após {try_count} tentativas")
        return pd.DataFrame()

    # ---------- Cache genérico (async) ----------

    async def _async_fetch_with_cache(self, cache_key: str, fetch_fn, ttl_seconds: Optional[int] = None):
        ttl = ttl_seconds or self._cache_ttl
        now = asyncio.get_running_loop().time()
        if cache_key in self._api_cache:
            cached_data, timestamp = self._api_cache[cache_key]
            if now - timestamp < ttl:
                return cached_data
        data = await fetch_fn()
        self._api_cache[cache_key] = (data, now)
        return data

    # ---------- Binance (async) ----------
    
    async def _fetch_klines_uncached(self, session: aiohttp.ClientSession, symbol, timeframe, limit=200):
        max_retries = 3
        base_delay = 1.0
        for attempt in range(max_retries):
            try:
                params = {"symbol": symbol, "interval": timeframe, "limit": limit}
                async with session.get(self.klines_api_url, params=params, timeout=aiohttp.ClientTimeout(total=10)) as res:
                    if res.status == 429:
                        delay = base_delay * (2 ** attempt) + random.uniform(0, 1)
                        logger.warning(
                            f"Rate limit klines {symbol} {timeframe}. Retry {attempt+1}/{max_retries} em {delay:.1f}s..."
                        )
                        await asyncio.sleep(delay)
                        continue
                    res.raise_for_status()
                    data = await res.json()
                    if not isinstance(data, list):
                        logger.debug(f"Resposta inesperada klines {symbol} {timeframe}: {str(data)[:160]}")
                        return pd.DataFrame()
                    df = pd.DataFrame(data, columns=[
                        'open_time','open','high','low','close','volume',
                        'close_time','qav','num_trades','tbbav','tbqav','ignore'
                    ])
                    for col in ['open','high','low','close','volume']:
                        df[col] = pd.to_numeric(df[col], errors="coerce")
                    return df
            except aiohttp.ClientError as e:
                logger.error(f"Req klines {symbol} {timeframe} ({attempt+1}/{max_retries}): {e}")
                if attempt < max_retries - 1:
                    await asyncio.sleep(base_delay * (2 ** attempt))
            except Exception as e:
                logger.error(f"Inesperado klines {symbol} {timeframe} ({attempt+1}/{max_retries}): {e}")
                if attempt < max_retries - 1:
                    await asyncio.sleep(base_delay * (2 ** attempt))
        logger.error(f"Falha persistente klines {symbol} {timeframe}. Retornando vazio.")
        return pd.DataFrame()

    # TTL por timeframe: TFs curtos expiram mais rápido para RSI não congelar
    _KLINE_TTL = {"5m": 60, "15m": 120, "1h": 120, "4h": 300, "1d": 600, "1w": 900, "1M": 1800}

    async def _fetch_klines(self, session: aiohttp.ClientSession, symbol, timeframe, limit=200):
        cache_key = f"klines_{symbol}_{timeframe}_{limit}"
        ttl = self._KLINE_TTL.get(timeframe, self._cache_ttl)
        return await self._async_fetch_with_cache(cache_key, lambda: self._fetch_klines_uncached(session, symbol, timeframe, limit), ttl_seconds=ttl)

    async def _fetch_symbol_price(self, session: aiohttp.ClientSession, symbol: str) -> float:
        cache_key = f"mark_price_{symbol}"
        async def _do_fetch():
            try:
                async with session.get(self.mark_price_api_url, params={"symbol": symbol}, timeout=aiohttp.ClientTimeout(total=5)) as r:
                    r.raise_for_status()
                    data = await r.json()
                    return float(data.get("markPrice", 0.0))
            except Exception as e:
                logger.debug(f"Falha markPrice {symbol}: {e}")
                return 0.0
        return float(await self._async_fetch_with_cache(cache_key, _do_fetch, ttl_seconds=15) or 0.0)

    # ---------- Tempo ----------
    
    async def _get_binance_server_time_async(self) -> int:
        """Versão async para buscar tempo do servidor Binance."""
        max_retries = 3
        for attempt in range(max_retries):
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.get(
                        "https://fapi.binance.com/fapi/v1/time",
                        timeout=aiohttp.ClientTimeout(total=5)
                    ) as res:
                        res.raise_for_status()
                        data = await res.json()
                        server_time_ms = data.get("serverTime")
                        if not server_time_ms:
                            raise ValueError("serverTime ausente")
                        now_ms = self.time_manager.now()
                        if abs(server_time_ms - now_ms) > 5000:
                            logger.debug(f"Skew {abs(server_time_ms - now_ms)}ms; retry...")
                            await asyncio.sleep(0.5)
                            continue
                        return server_time_ms
            except Exception as e:
                logger.debug(f"get time falha ({attempt+1}/{max_retries}): {e}")
                await asyncio.sleep(0.5)
        return self.time_manager.now()

    def _get_binance_server_time(self) -> int:
        """Método síncrono que chama versão async."""
        try:
            return asyncio.run(self._get_binance_server_time_async())
        except RuntimeError:
            # Já existe event loop rodando nesta thread (ex.: Jupyter/FastAPI)
            import concurrent.futures
            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as ex:
                fut = ex.submit(lambda: asyncio.run(self._get_binance_server_time_async()))
                return int(fut.result(timeout=10))
        except Exception as e:
            logger.debug(f"Erro ao buscar tempo Binance: {e}")
            return self.time_manager.now()

    # ---------- Cálculos técnicos (sync, wrap if needed) ----------
    
    def _calculate_atr(self, df: pd.DataFrame, period: int) -> float:
        if df is None or df.empty:
            return 0.0
        df = df.copy()
        df['h-l'] = df['high'] - df['low']
        df['h-pc'] = (df['high'] - df['close'].shift()).abs()
        df['l-pc'] = (df['low'] - df['close'].shift()).abs()
        df['tr'] = df[['h-l','h-pc','l-pc']].max(axis=1)
        atr = df['tr'].ewm(span=period, adjust=False).mean()
        try:
            return float(atr.iloc[-1])
        except Exception:
            return 0.0

    def _classify_regime(self, df: pd.DataFrame, atr_value: float):
        if df.empty:
            return "Desconhecido"
        avg_volume = df["volume"].tail(50).mean() if len(df) >= 50 else df["volume"].mean()
        last_volume = df["volume"].iloc[-1]
        vol_change = (last_volume / avg_volume) if (avg_volume and avg_volume > 0) else 1
        price = float(df["close"].iloc[-1])
        atr_pct = (atr_value / price) if price > 0 else 0
        high_vol = atr_pct > 0.01
        high_volume = vol_change > 1.2
        low_volume = vol_change < 0.8
        if high_vol and low_volume:
            return "Manipulação"
        elif high_vol and high_volume:
            return "Institucional"
        elif not high_vol and low_volume:
            return "Range"
        else:
            return "Acumulação"

    def _calculate_rsi(self, series: pd.Series, period: int) -> float:
        try:
            delta = series.diff()
            up = delta.clip(lower=0)
            down = -delta.clip(upper=0)
            roll_up = up.ewm(span=period, adjust=False).mean()
            roll_down = down.ewm(span=period, adjust=False).mean()
            rs = roll_up / roll_down
            rsi = 100 - (100 / (1 + rs))
            return float(rsi.iloc[-1])
        except Exception as e:
            logger.debug(f"Falha ao calcular RSI: {e}")
            return 0.0

    def _calculate_macd(self, series: pd.Series, fast: int, slow: int, signal: int) -> Tuple[float, float]:
        try:
            ema_fast = series.ewm(span=fast, adjust=False).mean()
            ema_slow = series.ewm(span=slow, adjust=False).mean()
            macd = ema_fast - ema_slow
            signal_line = macd.ewm(span=signal, adjust=False).mean()
            return float(macd.iloc[-1]), float(signal_line.iloc[-1])
        except Exception as e:
            logger.debug(f"Falha ao calcular MACD: {e}")
            return 0.0, 0.0

    def _calculate_adx(self, df: pd.DataFrame, period: int) -> float:
        try:
            if df is None or df.empty or len(df) < period + 1:
                return 0.0
            high = df['high']
            low = df['low']
            close = df['close']
            up_move = high.diff()
            down_move = low.shift() - low
            plus_dm = up_move.where((up_move > down_move) & (up_move > 0), 0.0)
            minus_dm = down_move.where((down_move > up_move) & (down_move > 0), 0.0)
            tr1 = (high - low)
            tr2 = (high - close.shift()).abs()
            tr3 = (low - close.shift()).abs()
            tr = pd.concat([tr1, tr2, tr3], axis=1).max(axis=1)
            atr = tr.ewm(span=period, adjust=False).mean()
            plus_di = 100 * (plus_dm.ewm(span=period, adjust=False).mean() / atr)
            minus_di = 100 * (minus_dm.ewm(span=period, adjust=False).mean() / atr)
            dx = 100 * (plus_di - minus_di).abs() / (plus_di + minus_di)
            adx = dx.ewm(span=period, adjust=False).mean()
            return float(adx.iloc[-1]) if not adx.empty else 0.0
        except Exception as e:
            logger.debug(f"Falha ao calcular ADX: {e}")
            return 0.0

    def _calculate_realized_volatility(self, series: pd.Series) -> float:
        try:
            returns = pd.Series(np.log(series / series.shift())).dropna()
            if returns.empty:
                return 0.0
            return float(returns.std())
        except Exception as e:
            logger.debug(f"Falha ao calcular volatilidade realizada: {e}")
            return 0.0

    # ---------- Contexto de mercado ----------
    
    def _calculate_market_context(self) -> dict:
        try:
            now_ny_iso = self.time_manager.now_ny_iso(timespec="seconds")
            now_ny = datetime.fromisoformat(now_ny_iso)
            dow = now_ny.weekday()
            is_holiday = False  # Cripto 24/7

            hour = now_ny.hour
            if 13 <= hour < 17:
                session = "NY_OVERLAP"
                phase = "ACTIVE"
                close_dt = now_ny.replace(hour=17, minute=0, second=0, microsecond=0)
            elif 17 <= hour < 22:
                session = "NY"
                phase = "ACTIVE"
                close_dt = now_ny.replace(hour=22, minute=0, second=0, microsecond=0)
            elif 22 <= hour or hour < 8:
                session = "ASIA"
                phase = "ACTIVE" if 0 <= hour < 8 else "OFF"
                close_dt = (now_ny + timedelta(days=1)).replace(hour=8, minute=0, second=0, microsecond=0) if hour >= 22 else now_ny.replace(hour=8, minute=0, second=0, microsecond=0)
            else:
                session = "EUROPE"
                phase = "ACTIVE"
                close_dt = now_ny.replace(hour=13, minute=0, second=0, microsecond=0)

            time_to_close = max(0, int((close_dt - now_ny).total_seconds()))
             
            return {
                "trading_session": session,
                "session_phase": phase,
                "time_to_session_close": time_to_close,
                "day_of_week": dow,
                "is_holiday": is_holiday,
                "market_hours_type": "EXTENDED"
            }
        except Exception as e:
            logger.debug(f"Falha ao calcular contexto de mercado: {e}")
            return {}

    # ---------- Ambiente de mercado ----------
    
    async def _calculate_market_environment(self, session: aiohttp.ClientSession) -> dict:
        env: Dict[str, Any] = {
            "volatility_regime": None,
            "trend_direction": None,
            "market_structure": None,
            "liquidity_environment": None,
            "risk_sentiment": None,
            "correlation_spy": None,
            "correlation_dxy": None,
            "correlation_gold": None,
        }
        try:
            df_daily = await self._fetch_klines(session, self.symbol, '1d', limit=CORRELATION_LOOKBACK + 10)
            if not df_daily.empty:
                df_daily = df_daily.copy()
                df_daily['close'] = pd.to_numeric(df_daily['close'], errors='coerce')
                vol = self._calculate_realized_volatility(df_daily['close'])
                low_pct, high_pct = VOLATILITY_PERCENTILES
                if vol < low_pct:
                    env["volatility_regime"] = "LOW"
                elif vol > high_pct:
                    env["volatility_regime"] = "HIGH"
                else:
                    env["volatility_regime"] = "NORMAL"
             
            mtf = await self._analyze_mtf_trends(session)
            ups = sum(1 for v in mtf.values() if v.get("tendencia") == "Alta")
            downs = sum(1 for v in mtf.values() if v.get("tendencia") == "Baixa")
            if ups > downs:
                env["trend_direction"] = "UP"
            elif downs > ups:
                env["trend_direction"] = "DOWN"
            else:
                env["trend_direction"] = "SIDEWAYS"
             
            regimes = [v.get("regime") for v in mtf.values()]
            if any(r == "Range" for r in regimes):
                env["market_structure"] = "RANGE_BOUND"
            elif any(r in ("Institucional", "Manipulação") for r in regimes):
                env["market_structure"] = "TRENDING"
            else:
                env["market_structure"] = "ACCUMULATION"
             
            env["liquidity_environment"] = "NORMAL"
             
            if ENABLE_ALPHAVANTAGE:
                # Tentar correlações via cache (históricos prefetched)
                from common.yfinance_cache import get_market_cache
                _cache = get_market_cache()
                _dxy_hist = _cache.get_sync("DXY_HISTORY")
                _sp500_hist = _cache.get_sync("SP500_HISTORY")
                _gold_hist = _cache.get_sync("GOLD_HISTORY")

                # BTC returns para correlação (já temos df_daily do bloco acima)
                _btc_returns = None
                if not df_daily.empty:
                    _btc_close = pd.to_numeric(df_daily["close"], errors="coerce").dropna()
                    if len(_btc_close) > 10:
                        _btc_returns = _btc_close.pct_change().dropna()

                if _btc_returns is not None:
                    for _label, _hist_df, _env_key in [
                        ("SP500", _sp500_hist, "correlation_spy"),
                        ("DXY", _dxy_hist, "correlation_dxy"),
                        ("GOLD", _gold_hist, "correlation_gold"),
                    ]:
                        try:
                            if _hist_df is not None and not _hist_df.empty and "close" in _hist_df.columns:
                                _ext_close = pd.to_numeric(_hist_df["close"], errors="coerce").dropna()
                                _ext_returns = _ext_close.pct_change().dropna()
                                _n = min(len(_btc_returns), len(_ext_returns), CORRELATION_LOOKBACK)
                                if _n >= 10:
                                    _corr = float(np.corrcoef(
                                        _btc_returns.values[-_n:],
                                        _ext_returns.values[-_n:],
                                    )[0, 1])
                                    env[_env_key] = round(_corr, 4)
                            else:
                                # Fallback: busca via método original
                                env[_env_key] = await self._compute_correlation(
                                    session, _label,
                                    EXTERNAL_MARKETS.get(_label, _label),
                                )
                        except Exception:
                            pass
             
            # FIX 5C: risk_sentiment must be consistent with Fear&Greed + VIX.
            # Correlation-based sentiment is overridden when macro data is extreme.
            corr_spy = env.get("correlation_spy")
            corr_dxy = env.get("correlation_dxy")
            if corr_spy is not None and corr_dxy is not None:
                if corr_spy > 0 and corr_dxy < 0:
                    env["risk_sentiment"] = "BULLISH"
                elif corr_spy < 0 and corr_dxy > 0:
                    env["risk_sentiment"] = "BEARISH"
                else:
                    env["risk_sentiment"] = "NEUTRAL"
            else:
                env["risk_sentiment"] = "NEUTRAL"
        except Exception as e:
            logger.debug(f"Falha ao calcular ambiente de mercado: {e}")
        return env

    async def _compute_correlation(
        self,
        session: aiohttp.ClientSession,
        name: str,
        ticker: str
    ) -> Optional[float]:
        """
        Calcula correlação entre BTCUSDT (Binance) e um ativo externo (DXY, SP500, GOLD, etc).

        Melhorias:
        - Usa retornos diários
        - Alinha as séries por posição (tamanho) em vez de timestamp, evitando NaN por falta de
          interseção perfeita de datas (BTC 24/7 vs índices apenas dias úteis).
        - Exige um número mínimo de pontos para ter correlação minimamente confiável.
        """
        try:
            if not ticker:
                return None

            # 1) Série principal (BTCUSDT) via Binance
            sym_df = await self._fetch_klines(
                session,
                self.symbol,
                '1d',
                limit=CORRELATION_LOOKBACK + 50
            )
            if sym_df.empty:
                return None

            sym_series = pd.to_numeric(sym_df['close'], errors='coerce').dropna()
            sym_returns = sym_series.pct_change().dropna()

            # 2) Série externa via yFinance
            #    Aqui usamos o "name" se ele estiver no TICKER_MAPPING (DXY, SP500, GOLD, etc.),
            #    senão usamos o próprio "ticker" vindo da config.
            symbol_key = name if name in TICKER_MAPPING else ticker
            ext_hist = await self._yfinance_history(
                symbol_key,
                period="180d",
                interval=YFINANCE_INTERVAL
            )
            if ext_hist.empty or 'close' not in ext_hist.columns:
                return None

            ext_series = pd.to_numeric(ext_hist['close'], errors='coerce').dropna()
            ext_returns = ext_series.pct_change().dropna()

            # 3) Alinhar por posição, não por timestamp
            max_len = min(len(sym_returns), len(ext_returns), CORRELATION_LOOKBACK)

            # Critério de qualidade: exigimos um número mínimo de pontos
            # para que a correlação não seja baseada em 2–3 candles apenas.
            MIN_POINTS = 10  # você pode ajustar para 5 ou expor isso em config.py
            if max_len < MIN_POINTS:
                # Muito pouca amostra para correlação estável
                logger.debug(
                    f"Correlação {name} ignorada: apenas {max_len} pontos (min={MIN_POINTS})"
                )
                return None

            sym_aligned = sym_returns.tail(max_len).reset_index(drop=True)
            ext_aligned = ext_returns.tail(max_len).reset_index(drop=True)

            corr = sym_aligned.corr(ext_aligned)
            if pd.isna(corr):
                return None

            corr_val = float(round(corr, 4))
            logger.debug(f"Correlação {name}: {corr_val} com n={max_len} pontos")
            return corr_val

        except Exception as e:
            logger.debug(f"Erro ao calcular correlação {name}: {e}")
            return None

    async def _analyze_mtf_trends(self, session: aiohttp.ClientSession):
        mtf_context = {}
        for tf in self.timeframes:
            limit_needed = max(self.ema_period, self.atr_period) * 3 + 20
            df = await self._fetch_klines(session, self.symbol, tf, limit=limit_needed)
            if not df.empty:
                df = df.copy()
                df['ema'] = df['close'].ewm(span=self.ema_period, adjust=False).mean()
                last_close = float(df['close'].iloc[-1])
                last_ema = float(df['ema'].iloc[-1])
                tendencia = "Alta" if last_close > last_ema else "Baixa"
                 
                rsi_short = self._calculate_rsi(df['close'], RSI_PERIODS.get('short', 14))
                rsi_long = self._calculate_rsi(df['close'], RSI_PERIODS.get('long', 21))
                macd_val, macd_sig = self._calculate_macd(
                    df['close'],
                    fast=MACD_FAST_PERIOD,
                    slow=MACD_SLOW_PERIOD,
                    signal=MACD_SIGNAL_PERIOD,
                )
                adx_val = self._calculate_adx(df[['high', 'low', 'close']], ADX_PERIOD)
                realized_vol = self._calculate_realized_volatility(df['close'])
                atr = self._calculate_atr(df, self.atr_period)
                regime = self._classify_regime(df, atr)
                 
                # Non-finite (NaN/±Inf) -> None (JSON null), política canônica
                # common/json_safe.py. 0.0 é valor legítimo e é preservado.
                mtf_context[tf] = {
                    "tendencia": tendencia,
                    "preco_atual": last_close,
                    f"mme_{self.ema_period}": round(last_ema, 2),
                    "atr": round(atr, 2),
                    "regime": regime,
                    "rsi_short": sanitize_json_safe(round(rsi_short, 2)) if rsi_short is not None else None,
                    "rsi_long": sanitize_json_safe(round(rsi_long, 2)) if rsi_long is not None else None,
                    "macd": sanitize_json_safe(round(macd_val, 4)) if macd_val is not None else None,
                    "macd_signal": sanitize_json_safe(round(macd_sig, 4)) if macd_sig is not None else None,
                    "adx": sanitize_json_safe(round(adx_val, 2)) if adx_val is not None else None,
                    "realized_vol": sanitize_json_safe(round(realized_vol, 4)) if realized_vol is not None else None,
                }
        return mtf_context

    # ---------- Intermarket / External ----------
    
    async def _fetch_intermarket_data(self, session: aiohttp.ClientSession):
        data = {}

        # Binance intermarket (mantém como está)
        for sym in self.intermarket_symbols:
            df = await self._fetch_klines(session, sym, '5m', limit=2)
            if not df.empty:
                last, prev = float(df['close'].iloc[-1]), float(df['close'].iloc[-2])
                data[sym] = {"preco_atual": last, "movimento": "Alta" if last > prev else "Baixa"}

        if not ENABLE_ALPHAVANTAGE:
            return data

        # DXY e TNX: ler do cache centralizado (prefetched)
        from common.yfinance_cache import get_market_cache
        cache = get_market_cache()

        dxy_cached = cache.get_sync("DXY")
        if dxy_cached is not None:
            data["DXY"] = dxy_cached
            # Manter _dxy_cache local sincronizado
            self._dxy_cache = dxy_cached.copy() if isinstance(dxy_cached, dict) else {"preco_atual": dxy_cached}
            self._dxy_cache_time = time.time()
        elif self._dxy_cache and (time.time() - self._dxy_cache_time) < 3600:
            cached = self._dxy_cache.copy()
            cached["source"] = f"{cached.get('source', 'unknown')}_cached"
            cached["cache_age_min"] = round((time.time() - self._dxy_cache_time) / 60, 1)
            data["DXY"] = cached
            logger.debug("DXY: usando cache local (%.1fmin)", cached["cache_age_min"])

        tnx_cached = cache.get_sync("TNX")
        if tnx_cached is not None:
            data["TNX"] = tnx_cached

        return data

    async def _fetch_external_markets(self, session: aiohttp.ClientSession):
        """Busca dados externos via cache centralizado (prefetched)."""
        ext_data: Dict[str, Any] = {}

        if not ENABLE_ALPHAVANTAGE:
            logger.info("External markets desabilitados")
            return ext_data

        from common.yfinance_cache import get_market_cache
        cache = get_market_cache()

        # Ler tudo do cache (populado pelo _prefetch_market_data)
        for key in ["DXY", "TNX", "SP500", "NASDAQ", "GOLD", "WTI", "VIX"]:
            cached = cache.get_sync(key)
            if cached is not None:
                ext_data[key] = cached

        # Fear & Greed
        fng = cache.get_sync("FEAR_GREED")
        if fng is not None:
            ext_data["FEAR_GREED"] = fng

        cached_count = len(ext_data)
        if cached_count > 0:
            logger.debug("External markets: %d/%d do cache", cached_count, 8)

        return ext_data

    # ---------- Derivativos ----------
    
    async def _fetch_liquidations_data(self, session: aiohttp.ClientSession, symbol, lookback_minutes=5):
        max_retries = 3
        base_delay = 1.0
        for attempt in range(max_retries):
            try:
                end_ms = self.time_manager.now() - 1000
                start_ms = end_ms - int(lookback_minutes) * 60_000
                now_ms = self.time_manager.now()
                if start_ms < (now_ms - 24 * 60 * 60 * 1000):
                    start_ms = now_ms - 24 * 60 * 60 * 1000
                if end_ms > now_ms + 5_000:
                    end_ms = now_ms
                params = {"symbol": symbol, "startTime": start_ms, "endTime": end_ms, "limit": 1000}
                async with session.get(self.liquidations_api_url, params=params, timeout=aiohttp.ClientTimeout(total=5)) as r:
                    if r.status == 204 or not await r.text():
                        return []
                    if r.status == 200:
                        return await r.json()
                    logger.debug(f"ForceOrders {r.status}: {(await r.text())[:200]}")
                    if r.status == 429 and attempt < max_retries - 1:
                        delay = base_delay * (2 ** attempt) + random.uniform(0, 1)
                        logger.warning(f"Rate limit liquidations. Retry {attempt+1}/{max_retries} em {delay:.1f}s...")
                        await asyncio.sleep(delay)
                        continue
                    return []
            except aiohttp.ClientError as e:
                logger.error(f"Req liquidations ({attempt+1}/{max_retries}): {e}")
                if attempt < max_retries - 1:
                    await asyncio.sleep(base_delay * (2 ** attempt))
            except Exception as e:
                logger.debug(f"ForceOrders exception ({attempt+1}/{max_retries}): {e}")
                if attempt < max_retries - 1:
                    await asyncio.sleep(base_delay * (2 ** attempt))
        logger.error(f"Falha persistente liquidations {symbol}. Retornando [].")
        return []

    def _build_liquidation_heatmap(self, liq_data):
        heatmap = {}
        if not liq_data:
            return heatmap
        for liq in liq_data:
            try:
                price = float(liq["price"])
                qty = float(liq["origQty"])
                side = liq.get("side", "")
                bucket = round(price / LIQUIDATION_MAP_DEPTH) * LIQUIDATION_MAP_DEPTH
                if bucket not in heatmap:
                    heatmap[bucket] = {"longs": 0.0, "shorts": 0.0}
                usd = price * qty
                if side == "SELL":
                    heatmap[bucket]["longs"] += usd
                elif side == "BUY":
                    heatmap[bucket]["shorts"] += usd
            except Exception:
                continue
        return {str(k): v for k, v in sorted(heatmap.items())}

    async def _fetch_derivatives_data(self, session: aiohttp.ClientSession):
        def _parse_finite_float(raw_value: Any) -> Optional[float]:
            if raw_value is None or isinstance(raw_value, bool):
                return None
            try:
                val = float(raw_value)
            except (TypeError, ValueError, OverflowError):
                return None
            return val if math.isfinite(val) else None

        derivatives_data = {}
        for sym in self.derivatives_symbols:
            try:
                async with session.get(self.funding_api_url, params={'symbol': sym, 'limit': 1}, timeout=aiohttp.ClientTimeout(total=5)) as fr:
                    fr.raise_for_status()
                    fr_data = await fr.json()
                    raw_fr = (
                        fr_data[-1].get("fundingRate")
                        if isinstance(fr_data, list) and fr_data and isinstance(fr_data[-1], dict)
                        else None
                    )
                    fr_parsed = _parse_finite_float(raw_fr)
                    funding_rate = fr_parsed * 100.0 if fr_parsed is not None else None
                async with session.get(self.open_interest_api_url, params={'symbol': sym}, timeout=aiohttp.ClientTimeout(total=5)) as oi:
                    oi.raise_for_status()
                    oi_data = await oi.json()
                    raw_oi = oi_data.get("openInterest") if isinstance(oi_data, dict) else None
                    open_interest = _parse_finite_float(raw_oi)
                async with session.get(
                    self.long_short_ratio_api_url,
                    params={'symbol': sym, 'period': '5m', 'limit': 1}, timeout=aiohttp.ClientTimeout(total=5)
                ) as ls:
                    ls.raise_for_status()
                    ls_data = await ls.json()
                    raw_ls = (
                        ls_data[0].get("longShortRatio")
                        if isinstance(ls_data, list) and ls_data and isinstance(ls_data[0], dict)
                        else None
                    )
                    long_short_ratio = _parse_finite_float(raw_ls)
                liq = await self._fetch_liquidations_data(session, sym, lookback_minutes=int(self.update_interval / 60))
                heatmap = self._build_liquidation_heatmap(liq)
                # Deriva longs/shorts_usd de OI + long_short_ratio (dados públicos disponíveis).
                # A heatmap de liquidações só tem eventos recentes → sempre zero em janelas quietas.
                raw_price = await self._fetch_symbol_price(session, sym)
                price = _parse_finite_float(raw_price)
                if (
                    open_interest is not None
                    and price is not None
                    and open_interest >= 0
                    and price > 0
                ):
                    _total_oi_usd = open_interest * price
                    open_interest_usd = round(_total_oi_usd, 2) if math.isfinite(_total_oi_usd) else None
                else:
                    _total_oi_usd = None
                    open_interest_usd = None

                if (
                    _total_oi_usd is not None
                    and math.isfinite(_total_oi_usd)
                    and long_short_ratio is not None
                    and long_short_ratio >= 0
                    and (1.0 + long_short_ratio) > 0
                ):
                    _longs_usd = round((_total_oi_usd * long_short_ratio) / (1.0 + long_short_ratio), 2)
                    _shorts_usd = round(_total_oi_usd - _longs_usd, 2)
                    totals = {"longs_usd": _longs_usd, "shorts_usd": _shorts_usd}
                else:
                    totals = {"longs_usd": None, "shorts_usd": None}

                derivatives_data[sym] = {
                    "funding_rate_percent": round(funding_rate, 4) if funding_rate is not None else None,
                    "open_interest": open_interest,
                    "open_interest_usd": open_interest_usd,
                    "long_short_ratio": long_short_ratio,
                    "liquidation_heatmap": heatmap,
                    **totals
                }
            except Exception as e:
                logger.debug(f"Erro derivativos {sym}: {e}")
        return derivatives_data

    # ---------- Pivots (Calculados) ----------

    async def _calculate_pivots(self, session: aiohttp.ClientSession) -> dict:
        """Calcula Pivot Points Clássicos (D/W/M) usando klines históricos.

        Nota (auditoria 2026-08-09): usa daily_pivot/weekly_pivot/monthly_pivot
        do support_resistance (iloc[-2] = período anterior COMPLETO, fix
        75bd3ec). O resultado é consumido por market_orchestrator
        (macro_context["pivots"]) e pelo institutional enricher — é a fonte
        PRIMÁRIA de event.pivot_points (source=classic).
        """
        pivots: Dict[str, Any] = {"daily": {}, "weekly": {}, "monthly": {}}
        try:
            # Daily (últimos 5 dias para garantir)
            df_d = await self._fetch_klines(session, self.symbol, '1d', limit=5)
            if not df_d.empty:
               # daily_pivot usa o último dia completo
               pivots["daily"] = daily_pivot(df_d)

            # Weekly
            df_w = await self._fetch_klines(session, self.symbol, '1w', limit=5)
            if not df_w.empty:
               pivots["weekly"] = weekly_pivot(df_w)
            
            # Monthly
            df_m = await self._fetch_klines(session, self.symbol, '1M', limit=5)
            if not df_m.empty:
               pivots["monthly"] = monthly_pivot(df_m)
            
            # Rastreabilidade: macro_context é reconstruído a cada
            # CONTEXT_UPDATE_INTERVAL_SECONDS (300s); eventos podem usar um
            # valor com até 5 min de idade — fixo durante o dia, aceitável,
            # mas registra quando foi calculado.
            pivots["calculated_at_ms"] = int(time.time() * 1000)
               
        except Exception as e:
            logger.debug(f"Falha calculo pivots: {e}")
            
        return pivots

    # ---------- On-chain / Sentimento ----------
    
    async def _fetch_onchain_sentiment(self, session: Optional[aiohttp.ClientSession] = None):
        sentiment: Dict[str, Any] = {"onchain": {}, "funding_agg": {}}

        # On-chain REAL (blockchain.info + mempool.space - gratuito)
        if self._onchain_fetcher:
            try:
                sentiment["onchain"] = await self._onchain_fetcher.fetch_all(session)
            except Exception as e:
                logger.debug(f"Dados on-chain reais indisponíveis: {e}")
                sentiment["onchain"] = {"status": "fetch_error", "is_real_data": False}
        else:
            sentiment["onchain"] = {"status": "fetcher_not_available", "is_real_data": False}

        # Funding agregado REAL (Binance premiumIndex - gratuito)
        if self._funding_aggregator:
            try:
                sentiment["funding_agg"] = await self._funding_aggregator.fetch_all(session)
            except Exception as e:
                logger.debug(f"Funding agregado indisponível: {e}")
                sentiment["funding_agg"] = {"status": "fetch_error", "is_real_data": False}
        else:
            sentiment["funding_agg"] = {"status": "fetcher_not_available", "is_real_data": False}

        # Positioning institucional REAL (Binance Futures - gratuito)
        if self._positioning_fetcher:
            try:
                snap = await self._positioning_fetcher.fetch_positioning("BTCUSDT", session)
                sentiment["positioning"] = snap.to_dict()
            except Exception as e:
                logger.debug(f"Positioning indisponível: {e}")
                sentiment["positioning"] = {"is_available": False, "is_stale": False, "error": str(e)}
        else:
            sentiment["positioning"] = {"is_available": False, "is_stale": False, "error": "fetcher_not_available"}

        return sentiment

    async def _fetch_positioning_context(self, session: Optional[aiohttp.ClientSession] = None) -> Dict[str, Any]:
        """Busca posicionamento institucional Binance Futures."""
        if self._positioning_fetcher:
            try:
                snap = await self._positioning_fetcher.fetch_positioning("BTCUSDT", session)
                return snap.to_dict()
            except Exception as e:
                logger.debug(f"Positioning indisponível: {e}")
                return {"is_available": False, "is_stale": False, "error": str(e)}
        return {"is_available": False, "is_stale": False, "error": "fetcher_not_available"}

    # ---------- Consolidação ----------
    
    async def _async_build_full_context(self, session: aiohttp.ClientSession):
        """
        Constrói contexto completo com fetches PARALELOS.

        FIX P3: Prefetch e gather rodam em PARALELO (antes era sequencial).
        Antes:  prefetch(6.6s) + gather(3.7s) = 10.3s
        Depois: max(prefetch, gather) ≈ 6.6s  (40% mais rápido)
        """
        from common.yfinance_cache import get_market_cache
        cache = get_market_cache()

        import time as _time
        _t_ctx = _time.monotonic()

        # FIX P3: Rodar prefetch EM PARALELO com as outras tasks
        # O prefetch popula o cache; as sub-funções leem do cache.
        # Na primeira execução, usam dados do ciclo anterior (ou vazio).
        # A partir do segundo ciclo, os dados estão sempre frescos.
        tasks = {
            "_prefetch": asyncio.create_task(
                self._prefetch_market_data(session, cache)
            ),
            "mtf": asyncio.create_task(self._analyze_mtf_trends(session)),
            "intermarket": asyncio.create_task(self._fetch_intermarket_data(session)),
            "external": asyncio.create_task(self._fetch_external_markets(session)),
            "derivatives": asyncio.create_task(self._fetch_derivatives_data(session)),
            "sentiment": asyncio.create_task(self._fetch_onchain_sentiment(session)),
            "positioning": asyncio.create_task(self._fetch_positioning_context(session)),
            "profile": asyncio.create_task(
                asyncio.to_thread(self.historical_profiler.update_profiles)
            ),
            "market_environment": asyncio.create_task(
                self._calculate_market_environment(session)
            ),
            "pivots": asyncio.create_task(self._calculate_pivots(session)),
        }

        _t0 = _time.monotonic()
        results = await asyncio.gather(
            *tasks.values(), return_exceptions=True,
        )
        logger.info("[TIMING] ctx parallel (prefetch+gather): %.0fms", (_time.monotonic() - _t0) * 1000)

        context = {}
        for key, result in zip(tasks.keys(), results):
            if key == "_prefetch":
                # Prefetch é interno, não vai para o contexto
                if isinstance(result, Exception):
                    logger.warning("Prefetch failed: %s: %s", type(result).__name__, result)
                continue
            if isinstance(result, Exception):
                logger.warning(
                    "Context section '%s' failed: %s: %s",
                    key, type(result).__name__, result,
                )
                context[key] = {} if key != "profile" else None
            else:
                context[key] = result

        context["market_context"] = self._calculate_market_context()
        context["timestamp"] = self.time_manager.now_iso()

        stats = cache.get_stats()
        logger.info(
            "Cache stats: hits=%d, misses=%d, hit_rate=%.1f%%",
            stats["hits"], stats["misses"], stats["hit_rate_pct"],
        )
        logger.info("[TIMING] _async_build_full_context total: %.0fms",
                    (_time.monotonic() - _t_ctx) * 1000)

        return context

    async def _prefetch_market_data(self, session: aiohttp.ClientSession, cache):
        """
        Busca todos os dados de mercado de uma vez (paralelo).
        Popula o cache para que as sub-funções não precisem re-buscar.
        """
        start = time.time()

        async def _yf_value(symbol: str, period: str = "5d") -> Optional[Dict[str, Any]]:
            """Wrapper: busca via _yfinance_history e retorna dict formatado."""
            try:
                hist = await self._yfinance_history(symbol, period=period, interval="1d")
                if hist is not None and not hist.empty and "close" in hist.columns:
                    last = float(hist["close"].iloc[-1])
                    prev = float(hist["close"].iloc[-2]) if len(hist) > 1 else last
                    return {
                        "preco_atual": round(last, 4),
                        "movimento": "Alta" if last > prev else "Baixa" if last < prev else "Neutro",
                        "source": "yfinance",
                        "ticker": TICKER_MAPPING.get(symbol, symbol),
                        "timestamp": datetime.now().isoformat(),
                    }
            except Exception as e:
                logger.debug("prefetch %s failed: %s", symbol, e)
            return None

        async def _fred_value(symbol: str) -> Optional[Dict[str, Any]]:
            """Wrapper: busca via FRED."""
            try:
                if self.fred_fetcher.is_failing(symbol):
                    return None
                value = await self.fred_fetcher.fetch_latest_value(symbol, session)
                if value is not None:
                    return {
                        "preco_atual": round(value, 4),
                        "movimento": "Neutro",
                        "source": "FRED",
                        "timestamp": datetime.now().isoformat(),
                    }
            except Exception as e:
                logger.debug("prefetch FRED %s failed: %s", symbol, e)
            return None

        async def _dxy_fetcher():
            """DXY: tenta FRED primeiro, fallback yfinance."""
            result = await _fred_value("DXY")
            if result is not None:
                logger.info("DXY: %.4f (FRED)", result["preco_atual"])
                return result
            result = await _yf_value("DXY", period="5d")
            if result is not None:
                logger.info("DXY: %.4f (yfinance)", result["preco_atual"])
            return result

        async def _tnx_fetcher():
            result = await _fred_value("TNX")
            if result is not None:
                logger.info("TNX: %.4f (FRED)", result["preco_atual"])
            return result

        async def _fng_fetcher():
            """Fear & Greed via alternative.me."""
            try:
                async with session.get(
                    "https://api.alternative.me/fng/?limit=2&format=json",
                    timeout=aiohttp.ClientTimeout(total=8),
                ) as resp:
                    if resp.status == 200:
                        fng_data = await resp.json()
                        entries = fng_data.get("data", [])
                        if entries:
                            current = entries[0]
                            prev_entry = entries[1] if len(entries) > 1 else current
                            fng_value = int(current.get("value", 50))
                            fng_prev = int(prev_entry.get("value", fng_value))
                            logger.info(
                                "Fear&Greed: %d (%s)",
                                fng_value, current.get("value_classification", ""),
                            )
                            return {
                                "preco_atual": fng_value,
                                "prev": fng_prev,
                                "movimento": "Alta" if fng_value > fng_prev else "Baixa" if fng_value < fng_prev else "Neutro",
                                "classification": current.get("value_classification", "Unknown"),
                                "source": "alternative.me",
                                "timestamp": datetime.now().isoformat(),
                            }
            except Exception as e:
                logger.debug("prefetch Fear&Greed failed: %s", e)
            return None

        async def _yf_history_fetcher(symbol: str, period: str = "180d"):
            """Busca dados históricos para correlações."""
            try:
                hist = await self._yfinance_history(symbol, period=period, interval="1d")
                if hist is not None and not hist.empty and "close" in hist.columns:
                    return hist
            except Exception as e:
                logger.debug("prefetch history %s failed: %s", symbol, e)
            return None

        if not ENABLE_ALPHAVANTAGE:
            return

        # Executar TUDO em paralelo
        fetch_tasks = [
            cache.get("DXY", fetcher=_dxy_fetcher),
            cache.get("TNX", fetcher=_tnx_fetcher),
            cache.get("SP500", fetcher=lambda: _yf_value("SP500")),
            cache.get("NASDAQ", fetcher=lambda: _yf_value("NASDAQ")),
            cache.get("GOLD", fetcher=lambda: _yf_value("GOLD")),
            cache.get("WTI", fetcher=lambda: _yf_value("WTI")),
            cache.get("VIX", fetcher=lambda: _yf_value("VIX")),
            cache.get("FEAR_GREED", fetcher=_fng_fetcher),
            # Históricos para correlações
            cache.get("DXY_HISTORY", fetcher=lambda: _yf_history_fetcher("DXY", "180d"), ttl=900),
            cache.get("SP500_HISTORY", fetcher=lambda: _yf_history_fetcher("SP500", "180d"), ttl=900),
            cache.get("GOLD_HISTORY", fetcher=lambda: _yf_history_fetcher("GOLD", "180d"), ttl=900),
        ]

        await asyncio.gather(*fetch_tasks, return_exceptions=True)

        elapsed = time.time() - start
        logger.info("Prefetch completo: %d assets em %.1fs", len(fetch_tasks), elapsed)

    @staticmethod
    def _adjust_risk_sentiment(ctx: dict) -> None:
        """FIX 5C: Override risk_sentiment when Fear&Greed / VIX are extreme."""
        env = ctx.get("market_environment")
        ext = ctx.get("external")
        if not isinstance(env, dict) or not isinstance(ext, dict):
            return

        fg_data = ext.get("FEAR_GREED", {}) or {}
        fg = fg_data.get("preco_atual")  # 0-100 scale
        vix_data = ext.get("VIX", {}) or {}
        vix = vix_data.get("preco_atual")

        # Fear & Greed extreme values dominate
        if fg is not None:
            try:
                fg = float(fg)
                if fg <= 20:
                    env["risk_sentiment"] = "RISK_OFF"
                    return
                if fg >= 80:
                    env["risk_sentiment"] = "RISK_ON"
                    return
            except (TypeError, ValueError):
                pass

        # High VIX = risk off
        if vix is not None:
            try:
                vix = float(vix)
                if vix > 25:
                    env["risk_sentiment"] = "RISK_OFF"
                    return
                if vix < 15:
                    env["risk_sentiment"] = "RISK_ON"
                    return
            except (TypeError, ValueError):
                pass

        # Otherwise keep correlation-based value (already set)

    @staticmethod
    def _validate_historical_vp(ctx: dict) -> None:
        """FIX 6A: Mark degenerate VP periods as insufficient_data."""
        hvp = ctx.get("historical_vp")
        if not isinstance(hvp, dict):
            return
        for period in ("daily", "weekly", "monthly"):
            vp = hvp.get(period)
            if not isinstance(vp, dict):
                continue
            poc = vp.get("poc", 0)
            vah = vp.get("vah", 0)
            val = vp.get("val", 0)
            if poc and vah and val and poc > 0:
                # Range < 0.01% of POC → degenerate (e.g. POC=VAH=VAL)
                if abs(vah - val) / poc < 0.0001:
                    vp["status"] = "insufficient_data"
                    vp["quality"] = "degenerate"

    async def _async_update_loop(self):
        logger.info("✅ Coletor de Contexto iniciado (async).")
        async with await self._build_retrying_session() as session:
            while True:
                try:
                    # FIX P3: Timeout global de 20s para nunca travar o loop
                    try:
                        ctx = await asyncio.wait_for(
                            self._async_build_full_context(session),
                            timeout=20.0,
                        )
                    except asyncio.TimeoutError:
                        logger.warning(
                            "⏰ Context build timeout (20s), usando cache anterior"
                        )
                        await asyncio.sleep(self.update_interval)
                        continue

                    # Adapt to v2.1.0 keys
                    final_ctx = ctx
                    final_ctx["mtf_trends"] = final_ctx.get("mtf", {})
                    final_ctx["historical_vp"] = final_ctx.get("profile", {})
                    final_ctx.setdefault("intermarket", {})
                    final_ctx.setdefault("sentiment", {})

                    # FIX 5C: Post-process risk_sentiment using Fear&Greed + VIX
                    # (external and market_environment are gathered independently)
                    self._adjust_risk_sentiment(final_ctx)

                    # FIX 6A: Mark degenerate historical_vp as insufficient_data
                    self._validate_historical_vp(final_ctx)

                    self._context_data = final_ctx
                    logger.info("✅ Contexto Macro atualizado.")
                except Exception as e:
                    logger.error(f"❌ Erro crítico loop: {e}", exc_info=True)
                await asyncio.sleep(self.update_interval)

    async def _async_mtf_fast_loop(self):
        """Atualiza apenas mtf_trends a cada 120s (RSI, ATR, etc.)."""
        MTF_REFRESH_INTERVAL = 120  # 2 minutos
        await asyncio.sleep(MTF_REFRESH_INTERVAL)  # skip first (full context já fez)
        async with await self._build_retrying_session() as session:
            while True:
                try:
                    fresh_mtf = await self._analyze_mtf_trends(session)
                    if fresh_mtf and self._context_data:
                        self._context_data["mtf"] = fresh_mtf
                        self._context_data["mtf_trends"] = fresh_mtf
                        logger.debug("🔄 MTF trends atualizados (fast loop)")
                except Exception as e:
                    logger.debug(f"MTF fast loop erro: {e}")
                await asyncio.sleep(MTF_REFRESH_INTERVAL)

    async def _async_start(self):
        loop = asyncio.get_running_loop()
        if self._yfinance_lock is None:
            self._yfinance_lock = asyncio.Lock()
        self._update_task = loop.create_task(self._async_update_loop())
        self._mtf_fast_task = loop.create_task(self._async_mtf_fast_loop())

    async def _async_stop(self):
        for task in (self._update_task, getattr(self, '_mtf_fast_task', None), getattr(self, '_external_task', None)):
            if task:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        logger.debug("Sessões aiohttp são fechadas automaticamente pelas tasks")

    async def _async_get_context(self):
        return self._context_data.copy()

    def start(self):
        if self._thread and self._thread.is_alive():
            return
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()

    def _run_loop(self):
        assert self._loop is not None
        asyncio.set_event_loop(self._loop)
        try:
            self._loop.run_until_complete(self._async_start())
            self._loop.run_forever()
        finally:
            try:
                pending = asyncio.all_tasks(loop=self._loop)
                for t in pending:
                    t.cancel()
                if pending:
                    self._loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
            except Exception:
                pass
            try:
                self._loop.close()
            except Exception:
                pass

    def stop(self):
        if not self._loop:
            return
        
        # Verificar se o loop está rodando antes de tentar parar
        if not self._loop.is_running():
            logger.debug("Loop já não está rodando")
            return
            
        try:
            fut = asyncio.run_coroutine_threadsafe(self._async_stop(), self._loop)
            fut.result(timeout=5)
        except Exception as e:
            logger.warning(f"Erro ao parar ContextCollector: {e}")
        finally:
            try:
                self._loop.call_soon_threadsafe(self._loop.stop)
            except Exception as e:
                logger.debug(f"Erro ao parar loop: {e}")
            
            if self._thread and self._thread.is_alive():
                self._thread.join(timeout=5)
            
            # Shutdown thread pool executor
            self._executor.shutdown(wait=False)

    def get_context(self) -> dict:
        if not self._loop:
            return {}
        fut = asyncio.run_coroutine_threadsafe(self._async_get_context(), self._loop)
        return fut.result(timeout=2) or {}