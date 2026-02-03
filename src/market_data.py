"""
Iron Dome V6.7 - Market Data Module (GodsEye 2.0)
Multi-Venue Price Discovery Edition

数据源：
- Coinbase Pro Spot (UMA Anchor, 40% weight)
- Binance Spot (Speed Scout, 30% weight)
- Bitstamp Spot (Backup, 15% weight)

核心算法：Signal Fusion Engine with EMA basis smoothing
"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Callable, Deque, Dict, Optional

import structlog

from .config import get_settings
from .feeds import BinanceFeed, CoinbaseFeed, BitstampFeedV2
from .market_data_fusion import SignalFusionEngine
from .basis_monitor import BasisMonitor

logger = structlog.get_logger(__name__)


# ============================================================================
# Data Structures
# ============================================================================

@dataclass
class PriceUpdate:
    """Price update with source tracking."""
    price: float
    timestamp: float
    source: str  # "coinbase", "binance", or "bitstamp"


@dataclass
class MarketDataState:
    """Combined market data state (GodsEye 2.0)."""
    # Current fused price
    fused_price: float = 0.0
    fused_price_timestamp: float = 0.0
    
    # Individual source prices (for monitoring)
    coinbase_price: float = 0.0
    binance_price: float = 0.0
    bitstamp_price: float = 0.0
    
    # Price velocity tracking (for Guard)
    price_history: Deque[PriceUpdate] = field(default_factory=lambda: deque(maxlen=100))
    price_velocity: float = 0.0  # Price change per second
    price_change_pct_1s: float = 0.0  # Price change percent over 1s window
    
    # Latency tracking
    coinbase_latency_ms: float = 0.0
    binance_latency_ms: float = 0.0
    bitstamp_latency_ms: float = 0.0
    
    last_coinbase_timestamp: float = 0.0
    last_binance_timestamp: float = 0.0
    last_bitstamp_timestamp: float = 0.0
    
    # Connection state
    coinbase_connected: bool = False
    binance_connected: bool = False
    bitstamp_connected: bool = False
    bitstamp_synced: bool = False
    
    # Heartbeat monitoring
    heartbeat_stale: bool = False
    heartbeat_last_alert: float = 0.0


# ============================================================================
# GodsEye 2.0 - Market Data Manager
# ============================================================================

class MarketDataManager:
    """
    Module 1: The GodsEye 2.0
    
    Multi-venue price discovery with signal fusion.
    
    Architecture:
    - Coinbase Pro: UMA anchor (40% weight)
    - Binance: Speed scout (30% weight)
    - Bitstamp: Backup source (15% weight)
    - Signal Fusion: EMA basis smoothing algorithm
    - Basis Monitor: Cross-venue basis tracking
    """
    
    def __init__(
        self,
        on_price_update: Optional[Callable[[float], None]] = None,
        on_latency_change: Optional[Callable[[str, float], None]] = None,
        on_heartbeat_stale: Optional[Callable[[str, float], None]] = None,
        on_basis_alarm: Optional[Callable[[str, float], None]] = None,
        heartbeat_timeout_seconds: float = 5.0,
    ):
        """
        Initialize GodsEye 2.0.
        
        Args:
            on_price_update: Callback for fused price updates
            on_latency_change: Callback for latency updates
            on_heartbeat_stale: Callback for stale feed detection
            on_basis_alarm: Callback for basis alarms
            heartbeat_timeout_seconds: Heartbeat timeout threshold
        """
        self.state = MarketDataState()
        
        # External callbacks
        self._on_price_update = on_price_update
        self._on_latency_change = on_latency_change
        self._on_heartbeat_stale = on_heartbeat_stale
        self._on_basis_alarm = on_basis_alarm
        
        # Heartbeat monitoring configuration
        self._heartbeat_timeout = heartbeat_timeout_seconds
        self._heartbeat_check_interval = 1.0
        self._heartbeat_task: Optional[asyncio.Task] = None
        
        # Initialize Signal Fusion Engine
        self._fusion = SignalFusionEngine()
        
        # Initialize Basis Monitor
        self._basis_monitor = BasisMonitor()
        
        # Initialize feeds
        self._coinbase = CoinbaseFeed(
            on_price_update=self._handle_coinbase_update,
            on_latency=self._handle_coinbase_latency,
        )
        self._binance = BinanceFeed(
            on_price_update=self._handle_binance_update,
            on_latency=self._handle_binance_latency,
        )
        self._bitstamp = BitstampFeedV2(
            on_price_update=self._handle_bitstamp_update,
            on_latency=self._handle_bitstamp_latency,
            on_synced=self._handle_bitstamp_synced,
        )
        
        # Velocity calculation
        self._velocity_window_seconds = 5.0
        self._price_history_1s: Deque[PriceUpdate] = deque()
        
        # Current market context (set by Navigator)
        self._current_market = None
        
        logger.info(
            "godseye_2_0_initialized",
            fusion_engine="active",
            basis_monitor="active",
            heartbeat_timeout=heartbeat_timeout_seconds
        )
    
    async def start(self) -> None:
        """Start all market data feeds and fusion engine."""
        logger.info("godseye_2_0_starting", feeds=["coinbase", "binance", "bitstamp"])
        
        await asyncio.gather(
            self._coinbase.start(),
            self._binance.start(),
            self._bitstamp.start(),
        )
        
        # Start heartbeat monitoring task
        self._heartbeat_task = asyncio.create_task(self._heartbeat_monitor_loop())
        
        logger.info("godseye_2_0_started")
    
    async def stop(self) -> None:
        """Stop all market data feeds."""
        logger.info("godseye_2_0_stopping")
        
        # Stop heartbeat monitoring
        if self._heartbeat_task:
            self._heartbeat_task.cancel()
            try:
                await self._heartbeat_task
            except asyncio.CancelledError:
                pass
        
        await asyncio.gather(
            self._coinbase.stop(),
            self._binance.stop(),
            self._bitstamp.stop(),
        )
        
        logger.info("godseye_2_0_stopped")
    
    # =========================================================================
    # Feed Update Handlers
    # =========================================================================
    
    def _handle_coinbase_update(self, price: float, timestamp: float) -> None:
        """Handle Coinbase price update."""
        self.state.coinbase_price = price
        self.state.coinbase_connected = True
        self.state.last_coinbase_timestamp = time.time()
        
        # Update basis monitor
        self._basis_monitor.update('coinbase_spot', price, timestamp)
        
        # Send to fusion engine
        fused = self._fusion.on_price_update('coinbase', price, timestamp)
        if fused:
            self._handle_fused_price_update(fused, timestamp)
        
        logger.debug("coinbase_update", price=f"{price:.2f}")
    
    def _handle_binance_update(self, price: float, timestamp: float) -> None:
        """Handle Binance price update."""
        self.state.binance_price = price
        self.state.binance_connected = True
        self.state.last_binance_timestamp = time.time()
        
        # Update basis monitor
        self._basis_monitor.update('binance_spot', price, timestamp)
        
        # Send to fusion engine
        fused = self._fusion.on_price_update('binance', price, timestamp)
        if fused:
            self._handle_fused_price_update(fused, timestamp)
        
        logger.debug("binance_update", price=f"{price:.2f}")
    
    def _handle_bitstamp_update(self, price: float, timestamp: float) -> None:
        """Handle Bitstamp price update."""
        self.state.bitstamp_price = price
        self.state.bitstamp_connected = True
        self.state.last_bitstamp_timestamp = time.time()
        
        # Update basis monitor
        self._basis_monitor.update('bitstamp_spot', price, timestamp)
        
        # Send to fusion engine
        fused = self._fusion.on_price_update('bitstamp', price, timestamp)
        if fused:
            self._handle_fused_price_update(fused, timestamp)
        
        logger.debug("bitstamp_update", price=f"{price:.2f}")
    
    def _handle_fused_price_update(self, fused_price: float, timestamp: float) -> None:
        """
        Handle fused price update from fusion engine.
        
        This is the final, UMA-aligned price used for quoting.
        """
        self.state.fused_price = fused_price
        self.state.fused_price_timestamp = timestamp
        
        # Record for velocity tracking
        self._record_price(fused_price, "fused")
        
        # Check basis alarms
        if self._fusion.should_halt():
            if self._on_basis_alarm:
                basis = self._fusion.get_current_basis()
                self._on_basis_alarm("HALT", basis)
        elif self._fusion.should_widen_spreads():
            if self._on_basis_alarm:
                basis = self._fusion.get_current_basis()
                self._on_basis_alarm("WARNING", basis)
        
        # Trigger external callback
        if self._on_price_update:
            self._on_price_update(fused_price)
        
        logger.debug(
            "fused_price_update",
            price=f"{fused_price:.2f}",
            basis=f"{self._fusion.get_current_basis():+.2f}"
        )
    
    # =========================================================================
    # Latency Handlers
    # =========================================================================
    
    def _handle_coinbase_latency(self, latency_ms: float) -> None:
        """Handle Coinbase latency update."""
        self.state.coinbase_latency_ms = latency_ms
        if self._on_latency_change:
            self._on_latency_change("coinbase", latency_ms)
    
    def _handle_binance_latency(self, latency_ms: float) -> None:
        """Handle Binance latency update."""
        self.state.binance_latency_ms = latency_ms
        if self._on_latency_change:
            self._on_latency_change("binance", latency_ms)
    
    def _handle_bitstamp_latency(self, latency_ms: float) -> None:
        """Handle Bitstamp latency update."""
        self.state.bitstamp_latency_ms = latency_ms
        if self._on_latency_change:
            self._on_latency_change("bitstamp", latency_ms)
    
    def _handle_bitstamp_synced(self) -> None:
        """Handle Bitstamp sync completion."""
        self.state.bitstamp_synced = True
        logger.info("bitstamp_orderbook_synced")
    
    # =========================================================================
    # Velocity Calculation
    # =========================================================================
    
    def _record_price(self, price: float, source: str) -> None:
        """Record price for velocity calculation."""
        now = time.time()
        update = PriceUpdate(
            price=price,
            timestamp=now,
            source=source,
        )
        
        self.state.price_history.append(update)
        self._price_history_1s.append(update)
        
        self._calculate_velocity()
        self._calculate_change_pct_1s()
    
    def _calculate_velocity(self) -> None:
        """Calculate price velocity over sliding window."""
        now = time.time()
        cutoff = now - self._velocity_window_seconds
        
        while self.state.price_history and self.state.price_history[0].timestamp < cutoff:
            self.state.price_history.popleft()
        
        if len(self.state.price_history) < 2:
            self.state.price_velocity = 0.0
            return
        
        oldest = self.state.price_history[0]
        newest = self.state.price_history[-1]
        time_delta = newest.timestamp - oldest.timestamp
        
        if time_delta > 0:
            price_delta = newest.price - oldest.price
            self.state.price_velocity = price_delta / time_delta
        else:
            self.state.price_velocity = 0.0
    
    def _calculate_change_pct_1s(self) -> None:
        """Calculate price change percent over 1 second window."""
        now = time.time()
        cutoff = now - 1.0
        
        while self._price_history_1s and self._price_history_1s[0].timestamp < cutoff:
            self._price_history_1s.popleft()
        
        if len(self._price_history_1s) < 2:
            self.state.price_change_pct_1s = 0.0
            return
        
        oldest = self._price_history_1s[0]
        newest = self._price_history_1s[-1]
        
        if oldest.price <= 0:
            self.state.price_change_pct_1s = 0.0
            return
        
        self.state.price_change_pct_1s = abs((newest.price - oldest.price) / oldest.price) * 100.0
    
    # =========================================================================
    # Public API
    # =========================================================================
    
    def get_reference_price(self) -> Optional[float]:
        """
        Get reference price for quoting (UMA-aligned fused price).
        
        This is the core method used by Brain for pricing.
        """
        if self.state.fused_price > 0:
            return self.state.fused_price
        return None
    
    def get_price_velocity(self) -> float:
        """Get current price velocity (for Guard)."""
        return self.state.price_velocity
    
    def get_price_change_pct(self, window_seconds: float = 1.0) -> float:
        """Get cached absolute price change percentage."""
        return self.state.price_change_pct_1s
    
    def get_price(self, source: str) -> Optional[float]:
        """
        Get current price from a specific data source.
        
        Args:
            source: Data source name ("coinbase", "binance", or "bitstamp")
        
        Returns:
            Current price from the specified source, or None if not available
        """
        if source == "coinbase":
            return self.state.coinbase_price if self.state.coinbase_price > 0 else None
        elif source == "binance":
            return self.state.binance_price if self.state.binance_price > 0 else None
        elif source == "bitstamp":
            return self.state.bitstamp_price if self.state.bitstamp_price > 0 else None
        return None
    
    def get_latency(self, source: str = "coinbase") -> float:
        """Get current latency for a feed."""
        if source == "coinbase":
            return self.state.coinbase_latency_ms
        elif source == "binance":
            return self.state.binance_latency_ms
        elif source == "bitstamp":
            return self.state.bitstamp_latency_ms
        return 0.0
    
    def get_basis_stats(self) -> Dict:
        """Get basis statistics from fusion engine."""
        return self._fusion.get_basis_stats()
    
    def get_basis_monitor_data(self) -> Dict:
        """Get full basis monitor dashboard data."""
        return self._basis_monitor.get_dashboard_data()
    
    def get_source_states(self) -> Dict:
        """Get all source states from fusion engine."""
        return self._fusion.get_source_states()
    
    def is_healthy(self) -> bool:
        """Check if market data feeds are healthy."""
        now = time.time()
        
        # Check Coinbase (must have update within last 5 seconds)
        coinbase_stale = (now - self.state.last_coinbase_timestamp) > 5.0
        
        # Check Binance (must have update within last 5 seconds)
        binance_stale = (now - self.state.last_binance_timestamp) > 5.0
        
        # Bitstamp is backup, not required for health
        
        # At least one of Coinbase or Binance must be fresh
        return not (coinbase_stale and binance_stale)
    
    def set_market(self, market) -> None:
        """
        Set current market context for price correlation.
        
        Called when Navigator switches to a new market.
        Used for future enhancements like market-specific price adjustments.
        
        Args:
            market: MarketMetadata instance
        """
        self._current_market = market
        logger.info(
            "market_data_market_set",
            market_id=market.market_id[:8] if market else None,
            strike_price=market.strike_price if market else None,
        )
    
    # =========================================================================
    # Heartbeat Monitoring
    # =========================================================================
    
    async def _heartbeat_monitor_loop(self) -> None:
        """Heartbeat monitoring loop."""
        logger.info("heartbeat_monitor_started", timeout=self._heartbeat_timeout)
        
        while True:
            try:
                await asyncio.sleep(self._heartbeat_check_interval)
                
                now = time.time()
                stale_feeds = []
                
                # Check Coinbase heartbeat
                if self.state.last_coinbase_timestamp > 0:
                    coinbase_age = now - self.state.last_coinbase_timestamp
                    if coinbase_age > self._heartbeat_timeout:
                        stale_feeds.append(("coinbase", coinbase_age))
                
                # Check Binance heartbeat
                if self.state.last_binance_timestamp > 0:
                    binance_age = now - self.state.last_binance_timestamp
                    if binance_age > self._heartbeat_timeout:
                        stale_feeds.append(("binance", binance_age))
                
                # Check Bitstamp heartbeat (only if synced)
                if self.state.bitstamp_synced and self.state.last_bitstamp_timestamp > 0:
                    bitstamp_age = now - self.state.last_bitstamp_timestamp
                    if bitstamp_age > self._heartbeat_timeout:
                        stale_feeds.append(("bitstamp", bitstamp_age))
                
                # Update state and trigger alerts
                if stale_feeds:
                    self.state.heartbeat_stale = True
                    
                    # Rate limit alerts (max once per 30 seconds)
                    if now - self.state.heartbeat_last_alert > 30.0:
                        self.state.heartbeat_last_alert = now
                        
                        for feed_name, age in stale_feeds:
                            logger.warning(
                                "heartbeat_stale_detected",
                                feed=feed_name,
                                age_seconds=f"{age:.1f}",
                                timeout=self._heartbeat_timeout,
                            )
                            
                            if self._on_heartbeat_stale:
                                self._on_heartbeat_stale(feed_name, age)
                else:
                    # All feeds healthy
                    if self.state.heartbeat_stale:
                        logger.info("heartbeat_recovered", message="All feeds receiving data")
                    self.state.heartbeat_stale = False
                    
            except asyncio.CancelledError:
                logger.info("heartbeat_monitor_stopped")
                break
            except Exception as e:
                logger.error("heartbeat_monitor_error", error=str(e))
                await asyncio.sleep(1.0)
    
    def is_heartbeat_healthy(self) -> bool:
        """Check if heartbeat is healthy."""
        return not self.state.heartbeat_stale
    
    def get_feed_ages(self) -> Dict[str, float]:
        """Get age of last update for each feed."""
        now = time.time()
        return {
            "coinbase": now - self.state.last_coinbase_timestamp if self.state.last_coinbase_timestamp > 0 else -1,
            "binance": now - self.state.last_binance_timestamp if self.state.last_binance_timestamp > 0 else -1,
            "bitstamp": now - self.state.last_bitstamp_timestamp if self.state.last_bitstamp_timestamp > 0 else -1,
        }


# Export
__all__ = [
    "MarketDataManager",
    "MarketDataState",
    "PriceUpdate",
]
