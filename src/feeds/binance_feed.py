"""
Iron Dome V6.7 - Binance Spot Feed
GodsEye 2.0 Architecture

Binance Spot WebSocket订阅 (速度先锋, 30%权重)
"""

from __future__ import annotations

import asyncio
import time
from typing import Callable, Dict, Optional

import orjson
import structlog
import websockets
from websockets.client import WebSocketClientProtocol

from ..config import get_settings

logger = structlog.get_logger(__name__)


class BinanceFeed:
    """
    Binance Spot WebSocket handler.
    
    Role: The Scout (fastest updates, 30% weight)
    
    WebSocket: wss://stream.binance.com:9443/ws
    Stream: btcusdt@ticker
    """
    
    def __init__(
        self,
        on_price_update: Optional[Callable[[float, float], None]] = None,
        on_latency: Optional[Callable[[float], None]] = None,
    ):
        """
        Initialize Binance feed.
        
        Args:
            on_price_update: Callback (mid_price, timestamp)
            on_latency: Callback (latency_ms)
        """
        self.settings = get_settings()
        self._ws: Optional[WebSocketClientProtocol] = None
        self._running = False
        self._task: Optional[asyncio.Task] = None
        
        # State
        self._best_bid: float = 0.0
        self._best_ask: float = 0.0
        self._last_update_time: float = 0.0
        
        # Callbacks
        self._on_price_update = on_price_update
        self._on_latency = on_latency
        
        logger.info(
            "binance_feed_initialized",
            url=self.settings.binance_ws_url,
            stream=self.settings.binance_stream,
        )
    
    async def start(self) -> None:
        """Start the Binance feed."""
        self._running = True
        self._task = asyncio.create_task(self._connection_loop())
        logger.info("binance_feed_started")
    
    async def stop(self) -> None:
        """Stop the Binance feed."""
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        if self._ws:
            await self._ws.close()
        logger.info("binance_feed_stopped")
    
    async def _connection_loop(self) -> None:
        """Main connection loop with auto-reconnect."""
        retry_delay = 1.0
        max_delay = 30.0
        while self._running:
            try:
                await self._connect_and_subscribe()
                retry_delay = 1.0
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(
                    "binance_connection_error",
                    error=str(e),
                    retry_delay_s=f"{retry_delay:.1f}",
                )
                await asyncio.sleep(retry_delay)
                retry_delay = min(max_delay, retry_delay * 2)
    
    async def _connect_and_subscribe(self) -> None:
        """Connect to Binance ticker stream."""
        # Binance uses a single-stream URL format
        stream_url = f"{self.settings.binance_ws_url}/{self.settings.binance_stream}"
        
        async with websockets.connect(
            stream_url,
            ping_interval=30,
            ping_timeout=10,
        ) as ws:
            self._ws = ws
            
            logger.info(
                "binance_subscribed",
                stream=self.settings.binance_stream
            )
            
            # Process messages (Binance streams auto-subscribe on connect)
            async for message in ws:
                if not self._running:
                    break
                await self._process_message(message)
    
    async def _process_message(self, message: str | bytes) -> None:
        """Process incoming Binance message."""
        try:
            data = orjson.loads(message)
            
            # Handle ticker update
            if data.get("e") == "24hrTicker":
                await self._handle_ticker(data)
                
        except orjson.JSONDecodeError as e:
            logger.error("binance_parse_error", error=str(e))
        except Exception as e:
            logger.error("binance_process_error", error=str(e))
    
    async def _handle_ticker(self, data: Dict) -> None:
        """
        Handle ticker update from Binance.
        
        Ticker format:
        {
            "e": "24hrTicker",
            "E": 1643211234567,  # Event time (ms)
            "s": "BTCUSDT",
            "b": "95234.00",     # Best bid price
            "a": "95235.00",     # Best ask price
            "B": "1.234",        # Best bid qty
            "A": "2.345"         # Best ask qty
        }
        """
        now = time.time()
        
        # Extract prices
        best_bid = float(data.get("b", 0))
        best_ask = float(data.get("a", 0))
        
        if best_bid > 0 and best_ask > 0:
            self._best_bid = best_bid
            self._best_ask = best_ask
            mid_price = (best_bid + best_ask) / 2.0
            
            # Calculate latency
            server_time_ms = int(data.get("E", 0))
            if server_time_ms > 0:
                server_time = server_time_ms / 1000.0
                latency_ms = (now - server_time) * 1000
                
                if self._on_latency:
                    self._on_latency(latency_ms)
            
            # Update timestamp
            self._last_update_time = now
            
            # Trigger callback
            if self._on_price_update:
                self._on_price_update(mid_price, now)
            
            logger.debug(
                "binance_price_update",
                mid=f"{mid_price:.2f}",
                bid=f"{best_bid:.2f}",
                ask=f"{best_ask:.2f}",
                spread=f"{best_ask - best_bid:.2f}",
            )
    
    def get_mid_price(self) -> Optional[float]:
        """Get current mid price."""
        if self._best_bid > 0 and self._best_ask > 0:
            return (self._best_bid + self._best_ask) / 2.0
        return None
    
    def get_last_update_age(self) -> float:
        """Get seconds since last update."""
        if self._last_update_time > 0:
            return time.time() - self._last_update_time
        return float('inf')
    
    def is_fresh(self, max_age_seconds: float = 5.0) -> bool:
        """Check if data is fresh."""
        return self.get_last_update_age() < max_age_seconds
