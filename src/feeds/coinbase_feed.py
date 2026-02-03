"""
Iron Dome V6.7 - Coinbase Pro Spot Feed
GodsEye 2.0 Architecture

Coinbase Pro WebSocket订阅 (UMA主要结算源, 40%权重)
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


class CoinbaseFeed:
    """
    Coinbase Pro Spot WebSocket handler.
    
    Role: The Anchor (UMA settlement source, 40% weight)
    
    WebSocket: wss://ws-feed.exchange.coinbase.com
    Subscription: ticker channel for BTC-USD
    """
    
    def __init__(
        self,
        on_price_update: Optional[Callable[[float, float], None]] = None,
        on_latency: Optional[Callable[[float], None]] = None,
    ):
        """
        Initialize Coinbase feed.
        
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
            "coinbase_feed_initialized",
            url=self.settings.coinbase_ws_url,
            product=self.settings.coinbase_product_id,
        )
    
    async def start(self) -> None:
        """Start the Coinbase feed."""
        self._running = True
        self._task = asyncio.create_task(self._connection_loop())
        logger.info("coinbase_feed_started")
    
    async def stop(self) -> None:
        """Stop the Coinbase feed."""
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        if self._ws:
            await self._ws.close()
        logger.info("coinbase_feed_stopped")
    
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
                    "coinbase_connection_error",
                    error=str(e),
                    retry_delay_s=f"{retry_delay:.1f}",
                )
                await asyncio.sleep(retry_delay)
                retry_delay = min(max_delay, retry_delay * 2)
    
    async def _connect_and_subscribe(self) -> None:
        """Connect to Coinbase and subscribe to ticker."""
        async with websockets.connect(
            self.settings.coinbase_ws_url,
            ping_interval=30,
            ping_timeout=10,
        ) as ws:
            self._ws = ws
            
            # Subscribe to ticker channel
            subscribe_msg = {
                "type": "subscribe",
                "product_ids": [self.settings.coinbase_product_id],
                "channels": ["ticker"]
            }
            await ws.send(orjson.dumps(subscribe_msg).decode())
            
            logger.info(
                "coinbase_subscribed",
                product=self.settings.coinbase_product_id
            )
            
            # Process messages
            async for message in ws:
                if not self._running:
                    break
                await self._process_message(message)
    
    async def _process_message(self, message: str | bytes) -> None:
        """Process incoming Coinbase message."""
        try:
            data = orjson.loads(message)
            msg_type = data.get("type", "")
            
            # Handle subscription confirmation
            if msg_type == "subscriptions":
                logger.debug("coinbase_subscription_confirmed")
                return
            
            # Handle ticker update
            if msg_type == "ticker":
                await self._handle_ticker(data)
                
        except orjson.JSONDecodeError as e:
            logger.error("coinbase_parse_error", error=str(e))
        except Exception as e:
            logger.error("coinbase_process_error", error=str(e))
    
    async def _handle_ticker(self, data: Dict) -> None:
        """
        Handle ticker update from Coinbase.
        
        Ticker format:
        {
            "type": "ticker",
            "sequence": 123456789,
            "product_id": "BTC-USD",
            "price": "95234.56",
            "best_bid": "95234.00",
            "best_ask": "95235.00",
            "time": "2026-01-31T12:34:56.789000Z"
        }
        """
        now = time.time()
        
        # Extract prices
        best_bid = float(data.get("best_bid", 0))
        best_ask = float(data.get("best_ask", 0))
        
        if best_bid > 0 and best_ask > 0:
            self._best_bid = best_bid
            self._best_ask = best_ask
            mid_price = (best_bid + best_ask) / 2.0
            
            # Calculate latency (Coinbase sends ISO timestamp)
            server_time_str = data.get("time", "")
            if server_time_str:
                try:
                    # Parse ISO format: 2026-01-31T12:34:56.789000Z
                    # Simple parsing for latency (approximate)
                    server_timestamp = self._parse_iso_timestamp(server_time_str)
                    latency_ms = (now - server_timestamp) * 1000
                    
                    if self._on_latency:
                        self._on_latency(latency_ms)
                except Exception as e:
                    logger.debug("coinbase_timestamp_parse_error", error=str(e))
            
            # Update timestamp
            self._last_update_time = now
            
            # Trigger callback
            if self._on_price_update:
                self._on_price_update(mid_price, now)
            
            logger.debug(
                "coinbase_price_update",
                mid=f"{mid_price:.2f}",
                bid=f"{best_bid:.2f}",
                ask=f"{best_ask:.2f}",
                spread=f"{best_ask - best_bid:.2f}",
            )
    
    def _parse_iso_timestamp(self, iso_str: str) -> float:
        """
        Parse ISO 8601 timestamp to Unix timestamp.
        
        Format: 2026-01-31T12:34:56.789000Z
        """
        # Simple implementation (for production, use dateutil.parser)
        from datetime import datetime
        dt = datetime.fromisoformat(iso_str.replace('Z', '+00:00'))
        return dt.timestamp()
    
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
