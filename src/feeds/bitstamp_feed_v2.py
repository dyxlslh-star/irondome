"""
Iron Dome V6.7 - Bitstamp Spot Feed V2
GodsEye 2.0 Architecture

Bitstamp Spot WebSocket订阅 (备份源, 15%权重)
保持原有的Hybrid Initialization逻辑
"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from dataclasses import dataclass
from enum import Enum, auto
from typing import Callable, Deque, Dict, Optional

import aiohttp
import orjson
import structlog
import websockets
from websockets.client import WebSocketClientProtocol

from ..config import get_settings

logger = structlog.get_logger(__name__)


class BitstampSyncState(Enum):
    """Bitstamp synchronization state machine."""
    DISCONNECTED = auto()
    BUFFERING = auto()
    FETCHING_SNAPSHOT = auto()
    APPLYING_BUFFER = auto()
    SYNCED = auto()


@dataclass
class BufferedEvent:
    """Buffered Bitstamp event for sync."""
    timestamp: float
    microtimestamp: int
    data: Dict


class BitstampFeedV2:
    """
    Bitstamp Spot WebSocket handler with Hybrid Initialization.
    
    Role: The Backup (15% weight, fallback source)
    
    Implements the same Hybrid Init logic as original BitstampFeed.
    """
    
    def __init__(
        self,
        on_price_update: Optional[Callable[[float, float], None]] = None,
        on_latency: Optional[Callable[[float], None]] = None,
        on_synced: Optional[Callable[[], None]] = None,
    ):
        """
        Initialize Bitstamp feed.
        
        Args:
            on_price_update: Callback (mid_price, timestamp)
            on_latency: Callback (latency_ms)
            on_synced: Callback when orderbook is synced
        """
        self.settings = get_settings()
        self._ws: Optional[WebSocketClientProtocol] = None
        self._session: Optional[aiohttp.ClientSession] = None
        self._running = False
        self._task: Optional[asyncio.Task] = None
        
        # State
        self._bids: Dict[float, float] = {}  # price -> size
        self._asks: Dict[float, float] = {}  # price -> size
        self._sync_state = BitstampSyncState.DISCONNECTED
        self._event_buffer: Deque[BufferedEvent] = deque(maxlen=1000)
        self._snapshot_microtimestamp: int = 0
        self._last_update_time: float = 0.0
        
        # Callbacks
        self._on_price_update = on_price_update
        self._on_latency = on_latency
        self._on_synced = on_synced
        
        logger.info(
            "bitstamp_feed_v2_initialized",
            ws_url=self.settings.bitstamp_ws_url,
            rest_url=self.settings.bitstamp_rest_url,
            channel=self.settings.bitstamp_channel,
        )
    
    async def start(self) -> None:
        """Start the Bitstamp feed."""
        self._running = True
        self._session = aiohttp.ClientSession()
        self._task = asyncio.create_task(self._connection_loop())
        logger.info("bitstamp_feed_v2_started")
    
    async def stop(self) -> None:
        """Stop the Bitstamp feed."""
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        if self._ws:
            await self._ws.close()
        if self._session:
            await self._session.close()
        logger.info("bitstamp_feed_v2_stopped")
    
    async def _connection_loop(self) -> None:
        """Main connection loop with auto-reconnect."""
        retry_delay = 1.0
        max_delay = 30.0
        while self._running:
            try:
                self._sync_state = BitstampSyncState.DISCONNECTED
                await self._connect_and_sync()
                retry_delay = 1.0
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(
                    "bitstamp_connection_error",
                    error=str(e),
                    retry_delay_s=f"{retry_delay:.1f}",
                )
                self._sync_state = BitstampSyncState.DISCONNECTED
                await asyncio.sleep(retry_delay)
                retry_delay = min(max_delay, retry_delay * 2)
    
    async def _connect_and_sync(self) -> None:
        """Connect to Bitstamp with Hybrid Initialization."""
        async with websockets.connect(
            self.settings.bitstamp_ws_url,
            ping_interval=30,
            ping_timeout=10,
        ) as ws:
            self._ws = ws
            
            # Clear buffer and start buffering
            self._event_buffer.clear()
            self._sync_state = BitstampSyncState.BUFFERING
            
            # Subscribe to diff orderbook
            subscribe_msg = {
                "event": "bts:subscribe",
                "data": {
                    "channel": self.settings.bitstamp_channel
                }
            }
            await ws.send(orjson.dumps(subscribe_msg).decode())
            
            logger.info("bitstamp_subscribed", channel=self.settings.bitstamp_channel)
            
            # Start snapshot fetch in background
            asyncio.create_task(self._fetch_and_apply_snapshot())
            
            # Process messages
            async for message in ws:
                if not self._running:
                    break
                await self._process_message(message)
    
    async def _fetch_and_apply_snapshot(self) -> None:
        """Fetch REST snapshot and apply buffered events."""
        self._sync_state = BitstampSyncState.FETCHING_SNAPSHOT
        
        try:
            # Small delay to accumulate buffer
            await asyncio.sleep(0.5)
            
            # Fetch snapshot via REST
            pair = self.settings.bitstamp_channel.replace("diff_order_book_", "")
            url = f"{self.settings.bitstamp_rest_url}/order_book/{pair}/"
            
            async with self._session.get(url) as response:
                if response.status != 200:
                    logger.error("bitstamp_snapshot_error", status=response.status)
                    return
                
                data = await response.read()
                snapshot = orjson.loads(data)
            
            # Get snapshot timestamp
            self._snapshot_microtimestamp = int(snapshot.get("microtimestamp", 0))
            
            logger.info(
                "bitstamp_snapshot_received",
                microtimestamp=self._snapshot_microtimestamp,
                bids=len(snapshot.get("bids", [])),
                asks=len(snapshot.get("asks", [])),
            )
            
            # Apply snapshot
            self._bids.clear()
            self._asks.clear()
            
            for bid in snapshot.get("bids", []):
                price, size = float(bid[0]), float(bid[1])
                if size > 0:
                    self._bids[price] = size
            
            for ask in snapshot.get("asks", []):
                price, size = float(ask[0]), float(ask[1])
                if size > 0:
                    self._asks[price] = size
            
            # Apply buffered events > snapshot timestamp
            self._sync_state = BitstampSyncState.APPLYING_BUFFER
            
            events_applied = 0
            for event in self._event_buffer:
                if event.microtimestamp > self._snapshot_microtimestamp:
                    self._apply_diff(event.data)
                    events_applied += 1
            
            logger.info(
                "bitstamp_buffer_applied",
                total_buffered=len(self._event_buffer),
                events_applied=events_applied,
            )
            
            # Mark as synced
            self._sync_state = BitstampSyncState.SYNCED
            self._event_buffer.clear()
            
            if self._on_synced:
                self._on_synced()
            
            logger.info("bitstamp_synced")
            
        except Exception as e:
            logger.error("bitstamp_snapshot_error", error=str(e))
            self._sync_state = BitstampSyncState.DISCONNECTED
    
    async def _process_message(self, message: str | bytes) -> None:
        """Process incoming Bitstamp message."""
        try:
            data = orjson.loads(message)
            event = data.get("event", "")
            
            # Handle subscription confirmation
            if event == "bts:subscription_succeeded":
                logger.debug("bitstamp_subscription_confirmed")
                return
            
            # Handle orderbook diff
            if event == "data" and "data" in data:
                await self._handle_diff(data["data"])
                
        except orjson.JSONDecodeError as e:
            logger.error("bitstamp_parse_error", error=str(e))
    
    async def _handle_diff(self, data: Dict) -> None:
        """Handle diff_order_book update."""
        now = time.time()
        microtimestamp = int(data.get("microtimestamp", 0))
        
        # Calculate latency
        if microtimestamp > 0:
            server_time = microtimestamp / 1_000_000
            latency_ms = (now - server_time) * 1000
            if self._on_latency:
                self._on_latency(latency_ms)
        
        # If still syncing, buffer the event
        if self._sync_state in (BitstampSyncState.BUFFERING, 
                                 BitstampSyncState.FETCHING_SNAPSHOT,
                                 BitstampSyncState.APPLYING_BUFFER):
            self._event_buffer.append(BufferedEvent(
                timestamp=now,
                microtimestamp=microtimestamp,
                data=data,
            ))
            return
        
        # If synced, apply directly
        if self._sync_state == BitstampSyncState.SYNCED:
            self._apply_diff(data)
            self._last_update_time = now
            
            # Calculate and trigger price update
            mid = self.get_mid_price()
            if mid and self._on_price_update:
                self._on_price_update(mid, now)
    
    def _apply_diff(self, data: Dict) -> None:
        """Apply diff update to orderbook."""
        for bid in data.get("bids", []):
            price, size = float(bid[0]), float(bid[1])
            if size <= 0:
                self._bids.pop(price, None)
            else:
                self._bids[price] = size
        
        for ask in data.get("asks", []):
            price, size = float(ask[0]), float(ask[1])
            if size <= 0:
                self._asks.pop(price, None)
            else:
                self._asks[price] = size
    
    def get_mid_price(self) -> Optional[float]:
        """Get current mid price."""
        if self._bids and self._asks:
            best_bid = max(self._bids.keys())
            best_ask = min(self._asks.keys())
            return (best_bid + best_ask) / 2.0
        return None
    
    def get_last_update_age(self) -> float:
        """Get seconds since last update."""
        if self._last_update_time > 0:
            return time.time() - self._last_update_time
        return float('inf')
    
    def is_fresh(self, max_age_seconds: float = 5.0) -> bool:
        """Check if data is fresh."""
        return self.get_last_update_age() < max_age_seconds
    
    def is_synced(self) -> bool:
        """Check if orderbook is synced."""
        return self._sync_state == BitstampSyncState.SYNCED
