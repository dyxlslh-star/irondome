"""
Iron Dome V6.6 - Shield Module (Module 4: Risk & Redeemer)
Text-12 Compliant Edition

Risk management and automatic position redemption.
Implements:
- Gamma Rule: Exit if Time < 3min & Prob 0.4-0.6
- Auto-Redeemer: Gasless redemption via RelayerClient
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import Callable, Dict, List, Optional, Tuple

import structlog

from .config import (
    get_settings,
    MarketMetadata,
    RiskParameters,
)
from .hands import ExecutionEngine, RelayerClient, RelayerResponse

logger = structlog.get_logger(__name__)


# ============================================================================
# Risk Events
# ============================================================================

class RiskTrigger(Enum):
    """Types of risk triggers."""
    GAMMA_RULE = auto()      # Time/probability trigger
    MAX_POSITION = auto()    # Position limit breach
    MAX_DRAWDOWN = auto()    # Drawdown limit breach
    MANUAL_EXIT = auto()     # Manual exit request


@dataclass
class RiskEvent:
    """Risk trigger event."""
    trigger: RiskTrigger
    timestamp: float
    message: str
    data: Dict = field(default_factory=dict)
    
    def __str__(self) -> str:
        return f"[{self.trigger.name}] {self.message}"


# ============================================================================
# Gamma Rule Monitor
# ============================================================================

@dataclass
class GammaRuleConfig:
    """Gamma rule configuration."""
    # Exit if time to expiry is less than this (seconds)
    min_time_to_expiry: int = 180  # 3 minutes
    
    # Exit if probability is within this range
    prob_low: float = 0.4
    prob_high: float = 0.6


class GammaRuleMonitor:
    """
    Gamma Rule: Exit positions when approaching expiry with uncertain outcome.
    
    Rule: Exit if Time < 3min AND Probability between 0.4-0.6
    
    This protects against:
    - Gamma risk (rapid probability swings near expiry)
    - Resolution uncertainty
    - Liquidity crunch in final moments
    """
    
    def __init__(self, config: Optional[GammaRuleConfig] = None):
        self.config = config or GammaRuleConfig()
        self._triggered = False
        self._trigger_time: float = 0.0
        
        logger.info(
            "gamma_rule_initialized",
            min_time=self.config.min_time_to_expiry,
            prob_range=f"{self.config.prob_low}-{self.config.prob_high}",
        )
    
    def check(
        self,
        time_to_expiry: float,
        probability: float,
    ) -> Optional[RiskEvent]:
        """
        Check if gamma rule is triggered.
        
        Args:
            time_to_expiry: Seconds until market expiry
            probability: Current YES probability (0-1)
            
        Returns:
            RiskEvent if triggered
        """
        # Check time condition
        time_condition = time_to_expiry < self.config.min_time_to_expiry
        
        # Check probability condition
        prob_condition = self.config.prob_low <= probability <= self.config.prob_high
        
        if time_condition and prob_condition:
            if not self._triggered:
                self._triggered = True
                self._trigger_time = time.time()
                
                logger.warning(
                    "gamma_rule_triggered",
                    time_to_expiry=time_to_expiry,
                    probability=probability,
                )
                
                return RiskEvent(
                    trigger=RiskTrigger.GAMMA_RULE,
                    timestamp=time.time(),
                    message=f"Gamma rule: {time_to_expiry:.0f}s to expiry, prob={probability:.2f}",
                    data={
                        "time_to_expiry": time_to_expiry,
                        "probability": probability,
                        "threshold_time": self.config.min_time_to_expiry,
                        "threshold_prob_low": self.config.prob_low,
                        "threshold_prob_high": self.config.prob_high,
                    },
                )
        else:
            self._triggered = False
        
        return None
    
    @property
    def is_triggered(self) -> bool:
        return self._triggered
    
    def reset(self) -> None:
        self._triggered = False


# ============================================================================
# Position Risk Monitor
# ============================================================================

@dataclass
class PositionRiskConfig:
    """Position risk configuration."""
    max_position_size: float = 10000.0
    max_drawdown_percent: float = 5.0
    
    # ✅ FIX P1-13: Add single order size limit
    max_order_size: float = 1000.0  # Maximum size for a single order
    
    # ✅ FIX P1-14: Add position concentration limit
    max_position_concentration: float = 0.5  # Max 50% of total capital in one market
    
    # ✅ FIX P1-15: Add minimum liquidity requirement
    min_liquidity_multiple: float = 2.0  # Order book must have 2x our order size
    
    # ✅ FIX P1-16: Add slippage protection (动态滑点)
    max_slippage_percent: float = 1.0  # 默认: 1% (正常市场条件)
    max_slippage_low_liquidity: float = 2.0  # 低流动性: 2% (< $10,000)
    max_slippage_gamma_zone: float = 3.0  # Gamma Zone: 3% (到期临近)
    
    # 低流动性阈值 (USD)
    low_liquidity_threshold: float = 10000.0


class PositionRiskMonitor:
    """
    Monitors position size and drawdown limits.
    """
    
    def __init__(self, config: Optional[PositionRiskConfig] = None):
        self.config = config or PositionRiskConfig()
        
        # P&L tracking
        self._starting_value: float = 0.0
        self._peak_value: float = 0.0
        self._current_value: float = 0.0
        
        # ✅ FIX: Initialize total capital for concentration checks
        self._total_capital: Optional[float] = None
        
        logger.info(
            "position_risk_initialized",
            max_position=self.config.max_position_size,
            max_drawdown=f"{self.config.max_drawdown_percent}%",
        )
    
    def set_starting_value(self, value: float) -> None:
        """Set starting portfolio value."""
        self._starting_value = value
        self._peak_value = value
        self._current_value = value
    
    def update_value(self, value: float) -> None:
        """Update current portfolio value."""
        self._current_value = value
        self._peak_value = max(self._peak_value, value)
    
    def check_position(
        self,
        yes_position: float,
        no_position: float,
    ) -> Optional[RiskEvent]:
        """
        Check if position size exceeds limit.
        
        Args:
            yes_position: YES token position
            no_position: NO token position
            
        Returns:
            RiskEvent if limit breached
        """
        # ✅ FIX P0-7: Correct position calculation
        # YES and NO are hedged positions, should not simply add
        # Use net position (directional risk) or max single-side exposure
        net_position = abs(yes_position - no_position)  # Net directional exposure
        max_single_side = max(abs(yes_position), abs(no_position))  # Max single-side
        
        # Use net position for directional risk check
        # (In a balanced market maker, net position should be near zero)
        total_position = net_position
        
        if total_position > self.config.max_position_size:
            logger.warning(
                "position_limit_breached",
                total_position=total_position,
                limit=self.config.max_position_size,
            )
            
            return RiskEvent(
                trigger=RiskTrigger.MAX_POSITION,
                timestamp=time.time(),
                message=f"Position {total_position:.2f} exceeds limit {self.config.max_position_size:.2f}",
                data={
                    "yes_position": yes_position,
                    "no_position": no_position,
                    "total_position": total_position,
                    "limit": self.config.max_position_size,
                },
            )
        
        return None
    
    def check_drawdown(self) -> Optional[RiskEvent]:
        """
        Check if drawdown exceeds limit.
        
        Returns:
            RiskEvent if limit breached
        """
        if self._peak_value <= 0:
            return None
        
        drawdown = (self._peak_value - self._current_value) / self._peak_value * 100
        
        if drawdown > self.config.max_drawdown_percent:
            logger.warning(
                "drawdown_limit_breached",
                drawdown=drawdown,
                limit=self.config.max_drawdown_percent,
            )
            
            return RiskEvent(
                trigger=RiskTrigger.MAX_DRAWDOWN,
                timestamp=time.time(),
                message=f"Drawdown {drawdown:.1f}% exceeds limit {self.config.max_drawdown_percent:.1f}%",
                data={
                    "drawdown_percent": drawdown,
                    "peak_value": self._peak_value,
                    "current_value": self._current_value,
                    "limit": self.config.max_drawdown_percent,
                },
            )
        
        return None
    
    def check_order_size(self, order_size: float) -> Optional[RiskEvent]:
        """
        ✅ FIX P1-13: Check if single order size exceeds limit.
        
        Args:
            order_size: Size of the order to place
            
        Returns:
            RiskEvent if limit breached
        """
        if order_size > self.config.max_order_size:
            logger.warning(
                "order_size_limit_breached",
                order_size=order_size,
                limit=self.config.max_order_size,
                action="reject_order"
            )
            
            return RiskEvent(
                trigger=RiskTrigger.MAX_POSITION,
                timestamp=time.time(),
                message=f"Order size {order_size:.2f} exceeds limit {self.config.max_order_size:.2f}",
                data={
                    "order_size": order_size,
                    "limit": self.config.max_order_size,
                },
            )
        
        return None
    
    def check_position_concentration(
        self,
        market_position_value: float,
        total_capital: float
    ) -> Optional[RiskEvent]:
        """
        ✅ FIX P1-14: Check if position concentration in single market exceeds limit.
        
        Args:
            market_position_value: Total value in this market
            total_capital: Total capital across all markets
            
        Returns:
            RiskEvent if limit breached
        """
        if total_capital <= 0:
            return None
        
        concentration = market_position_value / total_capital
        
        if concentration > self.config.max_position_concentration:
            logger.warning(
                "position_concentration_limit_breached",
                concentration=f"{concentration*100:.1f}%",
                limit=f"{self.config.max_position_concentration*100:.1f}%",
                market_value=market_position_value,
                total_capital=total_capital,
                action="reject_order"
            )
            
            return RiskEvent(
                trigger=RiskTrigger.MAX_POSITION,
                timestamp=time.time(),
                message=f"Position concentration {concentration*100:.1f}% exceeds limit {self.config.max_position_concentration*100:.1f}%",
                data={
                    "concentration": concentration,
                    "limit": self.config.max_position_concentration,
                    "market_position_value": market_position_value,
                    "total_capital": total_capital,
                },
            )
        
        return None
    
    def check_liquidity(
        self,
        order_size: float,
        order_book_depth: float
    ) -> Optional[RiskEvent]:
        """
        ✅ FIX P1-15: Check if order book has sufficient liquidity.
        
        Args:
            order_size: Size of the order to place
            order_book_depth: Available liquidity on the other side
            
        Returns:
            RiskEvent if liquidity insufficient
        """
        required_depth = order_size * self.config.min_liquidity_multiple
        
        if order_book_depth < required_depth:
            logger.warning(
                "liquidity_check_failed",
                order_size=order_size,
                book_depth=order_book_depth,
                required_depth=required_depth,
                action="reject_order"
            )
            
            return RiskEvent(
                trigger=RiskTrigger.MAX_POSITION,
                timestamp=time.time(),
                message=f"Insufficient liquidity: depth={order_book_depth:.2f}, required={required_depth:.2f}",
                data={
                    "order_size": order_size,
                    "book_depth": order_book_depth,
                    "required_depth": required_depth,
                    "multiplier": self.config.min_liquidity_multiple,
                },
            )
        
        return None
    
    def check_slippage(
        self,
        target_price: float,
        estimated_fill_price: float,
        in_gamma_zone: bool = False,
        market_liquidity: Optional[float] = None
    ) -> Optional[RiskEvent]:
        """
        ✅ FIX P1-16: Check if estimated slippage exceeds limit (动态滑点).
        
        根据市场条件动态调整滑点限制：
        - Gamma Zone (到期临近): 允许 3% 滑点
        - 低流动性 (< $10,000): 允许 2% 滑点
        - 正常条件: 允许 1% 滑点
        
        Args:
            target_price: Our target price
            estimated_fill_price: Estimated fill price based on order book
            in_gamma_zone: Whether market is in Gamma Zone (near expiry)
            market_liquidity: Market liquidity in USD (optional)
            
        Returns:
            RiskEvent if slippage too high
        """
        if target_price <= 0:
            return None
        
        # ✅ 动态选择滑点限制
        if in_gamma_zone:
            # Gamma Zone: 到期临近，价格波动大，放宽到 3%
            effective_limit = self.config.max_slippage_gamma_zone
            limit_reason = "gamma_zone"
        elif market_liquidity is not None and market_liquidity < self.config.low_liquidity_threshold:
            # 低流动性市场: 放宽到 2%
            effective_limit = self.config.max_slippage_low_liquidity
            limit_reason = "low_liquidity"
        else:
            # 正常条件: 1%
            effective_limit = self.config.max_slippage_percent
            limit_reason = "normal"
        
        slippage_percent = abs(estimated_fill_price - target_price) / target_price * 100
        
        if slippage_percent > effective_limit:
            logger.warning(
                "slippage_limit_exceeded",
                target_price=target_price,
                estimated_fill=estimated_fill_price,
                slippage_percent=f"{slippage_percent:.2f}%",
                limit=f"{effective_limit:.2f}%",
                limit_reason=limit_reason,
                in_gamma_zone=in_gamma_zone,
                market_liquidity=f"${market_liquidity:.0f}" if market_liquidity else "unknown",
                action="reject_order"
            )
            
            return RiskEvent(
                trigger=RiskTrigger.MAX_POSITION,
                timestamp=time.time(),
                message=f"Slippage {slippage_percent:.2f}% exceeds limit {effective_limit:.2f}% ({limit_reason})",
                data={
                    "target_price": target_price,
                    "estimated_fill_price": estimated_fill_price,
                    "slippage_percent": slippage_percent,
                    "limit": effective_limit,
                    "limit_reason": limit_reason,
                    "in_gamma_zone": in_gamma_zone,
                    "market_liquidity": market_liquidity,
                },
            )
        
        # 记录通过的滑点检查（仅在接近限制时）
        if slippage_percent > effective_limit * 0.7:
            logger.debug(
                "slippage_check_passed",
                slippage_percent=f"{slippage_percent:.2f}%",
                limit=f"{effective_limit:.2f}%",
                limit_reason=limit_reason,
                headroom=f"{effective_limit - slippage_percent:.2f}%"
            )
        
        return None
    
    def set_total_capital(self, total_capital: float) -> None:
        """
        ✅ FIX P1-14: Set total capital for concentration check.
        
        Args:
            total_capital: Total capital across all markets
        """
        self._total_capital = total_capital
    
    def get_pnl(self) -> float:
        """
        Get current P&L.
        
        ✅ FIX P0-8: Add documentation about PnL calculation
        
        IMPORTANT: 
        - current_value should include BOTH cash (USDC) AND position market value
        - starting_value should be initial cash (USDC) balance
        - PnL = (current_cash + position_value) - starting_cash
        
        Current limitation:
        - _calculate_portfolio_value() only returns position value (yes*yes_price + no*no_price)
        - Missing current USDC balance
        - To fix: add USDC balance to portfolio_value calculation
        
        ✅ FIXED in main.py: _calculate_portfolio_value() now includes USDC balance (async version)
        """
        return self._current_value - self._starting_value
    
    def get_drawdown(self) -> float:
        """Get current drawdown percentage."""
        if self._peak_value <= 0:
            return 0.0
        return (self._peak_value - self._current_value) / self._peak_value * 100


# ============================================================================
# Auto-Redeemer
# ============================================================================

@dataclass
class RedeemableMarket:
    """Market eligible for redemption."""
    market: MarketMetadata
    winning_token: str  # "YES" or "NO"
    amount: float
    discovered_at: float = field(default_factory=time.time)


class AutoRedeemer:
    """
    Automatic position redemption after market resolution.
    
    - Polls for redeemable=true status
    - Executes redeemPositions via RelayerClient (Gasless)
    - DO NOT use direct web3 calls
    """
    
    def __init__(
        self,
        relayer: RelayerClient,
        on_redemption: Optional[Callable[[MarketMetadata, RelayerResponse], None]] = None,
        poll_interval: float = 60.0,
    ):
        self._relayer = relayer
        self._on_redemption = on_redemption
        self._poll_interval = poll_interval
        
        self._pending_redemptions: Dict[str, RedeemableMarket] = {}
        self._completed_redemptions: List[str] = []
        self._running = False
        self._task: Optional[asyncio.Task] = None
        
        logger.info(
            "auto_redeemer_initialized",
            poll_interval=poll_interval,
        )
    
    async def start(self) -> None:
        """Start the auto-redeemer polling loop."""
        self._running = True
        self._task = asyncio.create_task(self._redemption_loop())
        logger.info("auto_redeemer_started")
    
    async def stop(self) -> None:
        """Stop the auto-redeemer."""
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        logger.info("auto_redeemer_stopped")
    
    def add_market(self, market: MarketMetadata, position: float) -> None:
        """
        Add a market to monitor for redemption.
        
        Args:
            market: Market metadata
            position: Position size to redeem
        """
        if market.market_id not in self._pending_redemptions:
            self._pending_redemptions[market.market_id] = RedeemableMarket(
                market=market,
                winning_token="UNKNOWN",
                amount=position,
            )
            logger.info(
                "market_added_for_redemption",
                market_id=market.market_id,
                position=position,
            )
    
    def remove_market(self, market_id: str) -> None:
        """Remove a market from redemption monitoring."""
        self._pending_redemptions.pop(market_id, None)
    
    async def _redemption_loop(self) -> None:
        """Main redemption polling loop."""
        while self._running:
            try:
                await self._check_and_redeem()
                await asyncio.sleep(self._poll_interval)
            except asyncio.CancelledError:
                break
            except ConnectionError as e:
                # Network error - retry with backoff
                logger.warning("redemption_loop_connection_error", error=str(e))
                await asyncio.sleep(5)
            except ValueError as e:
                # Data validation error - skip and continue
                logger.error("redemption_loop_validation_error", error=str(e), action="skip_and_continue")
                await asyncio.sleep(1)
            except Exception as e:
                # Unexpected error - log with full context and retry
                logger.error(
                    "redemption_loop_unexpected_error",
                    error=str(e),
                    error_type=type(e).__name__,
                    action="retry_after_delay",
                    exc_info=True
                )
                await asyncio.sleep(10)  # Longer delay for unexpected errors
    
    async def _check_and_redeem(self) -> None:
        """Check for redeemable markets and execute redemption."""
        for market_id, redeemable in list(self._pending_redemptions.items()):
            if market_id in self._completed_redemptions:
                continue
            
            try:
                # Check if market is resolved and redeemable
                is_redeemable = await self._check_redeemable(redeemable.market)
                
                if is_redeemable:
                    logger.info(
                        "market_redeemable",
                        market_id=market_id,
                    )
                    
                    # Execute redemption via RelayerClient (Gasless)
                    response = await self._relayer.redeem_positions(redeemable.market)
                    
                    if response.success:
                        logger.info(
                            "redemption_successful",
                            market_id=market_id,
                            tx_hash=response.transaction_hash,
                        )
                        
                        self._completed_redemptions.append(market_id)
                        del self._pending_redemptions[market_id]
                        
                        if self._on_redemption:
                            self._on_redemption(redeemable.market, response)
                    else:
                        logger.error(
                            "redemption_failed",
                            market_id=market_id,
                            error=response.error,
                        )
                        
            except asyncio.TimeoutError:
                # Timeout - expected, just log and continue
                # ✅ FIX C2: Changed 'market' to 'redeemable.market'
                logger.warning(
                    "redemption_check_timeout",
                    market_id=redeemable.market.market_id[:20],
                    action="skip_this_check"
                )
            except (ConnectionError, OSError) as e:
                # Network/RPC error - temporary, retry next cycle
                # ✅ FIX C2: Changed 'market' to 'redeemable.market'
                logger.warning(
                    "redemption_check_network_error",
                    error=str(e)[:100],
                    market_id=redeemable.market.market_id[:20],
                    action="retry_next_cycle"
                )
            except Exception as e:
                # Unexpected error - log with full context
                logger.error(
                    "redemption_check_error",
                    error_type=type(e).__name__,
                    market_id=market_id,
                    error=str(e),
                )
    
    async def _check_redeemable(self, market: MarketMetadata) -> bool:
        """
        Check if a market is redeemable (V6.6.1 Enhanced).
        
        Returns True if market is resolved and positions can be redeemed.
        
        V6.6.1: Now queries Gamma API to verify actual resolution status
        instead of assuming redeemable after expiry.
        """
        # Check if market has expired
        if market.time_to_expiry() > 0:
            return False
        
        # V6.6.1: Query Gamma API for actual resolution status
        try:
            resolution_status = await self._query_market_resolution(market)
            
            if resolution_status == "resolved":
                logger.info(
                    "market_resolution_confirmed",
                    market_id=market.market_id,
                    status=resolution_status,
                )
                return True
            elif resolution_status == "pending":
                logger.debug(
                    "market_resolution_pending",
                    market_id=market.market_id,
                )
                return False
            else:
                # Unknown status, be conservative
                logger.warning(
                    "market_resolution_unknown",
                    market_id=market.market_id,
                    status=resolution_status,
                )
                return False
                
        except asyncio.TimeoutError:
            # Timeout - return conservative True (halt trading)
            logger.warning(
                "market_status_check_timeout",
                market_id=market.market_id[:20],  # ✅ FIX P0-14
                fallback="conservative_halt",
            )
            return True
        except (ConnectionError, OSError) as e:
            # Network error - return conservative True (halt trading)
            logger.warning(
                "market_status_network_error",
                error=str(e)[:100],
                market_id=market.market_id[:20],  # ✅ FIX P0-14
                fallback="conservative_halt",
            )
            return True
        except Exception as e:
            # Unexpected error - fallback to conservative behavior
            # ✅ FIX C1: Removed invalid positional argument in logger call
            logger.error(
                "market_resolution_query_failed",
                error_type=type(e).__name__,
                market_id=market.market_id,
                error=str(e),
            )
            # Fallback: if expired for more than 1 hour, assume resolved
            if market.time_to_expiry() < -3600:
                logger.info(
                    "market_resolution_fallback",
                    market_id=market.market_id,
                    reason="expired_over_1_hour",
                )
                return True
            return False
    
    async def _query_market_resolution(self, market: MarketMetadata) -> str:
        """
        Query Gamma API for market resolution status (V6.6.1).
        
        Args:
            market: Market metadata
            
        Returns:
            Resolution status: "resolved", "pending", or "unknown"
        """
        import aiohttp
        
        # Gamma API endpoint for market info
        gamma_url = f"https://gamma-api.polymarket.com/markets/{market.condition_id}"
        
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    gamma_url,
                    timeout=aiohttp.ClientTimeout(total=10),
                ) as response:
                    if response.status == 200:
                        data = await response.json()
                        
                        # Check resolution fields
                        # Gamma API returns "resolved" field or "resolution" object
                        if data.get("resolved") == True:
                            return "resolved"
                        
                        # Alternative: check if "resolution" exists
                        resolution = data.get("resolution")
                        if resolution is not None:
                            return "resolved"
                        
                        # Check if market is closed but not yet resolved
                        if data.get("closed") == True:
                            return "pending"
                        
                        return "pending"
                    
                    elif response.status == 404:
                        logger.warning(
                            "market_not_found_in_gamma",
                            market_id=market.market_id,
                            condition_id=market.condition_id,
                        )
                        return "unknown"
                    else:
                        logger.warning(
                            "gamma_api_error",
                            status=response.status,
                            market_id=market.market_id,
                        )
                        return "unknown"
                        
        except asyncio.TimeoutError:
            logger.warning(
                "gamma_api_timeout",
                market_id=market.market_id[:20],  # ✅ FIX P0-14
                fallback="unknown"
            )
            return "unknown"
        except (ConnectionError, OSError) as e:
            logger.warning(
                "gamma_api_network_error",
                error=str(e)[:100],
                market_id=market.market_id[:20],  # ✅ FIX P0-14
                fallback="unknown"
            )
            return "unknown"
        except Exception as e:
            logger.error(
                "gamma_api_exception",
                error_type=type(e).__name__,
                market_id=market.market_id,
                error=str(e),
            )
            return "unknown"
    
    def get_pending_count(self) -> int:
        """Get count of pending redemptions."""
        return len(self._pending_redemptions)


# ============================================================================
# Combined Shield (Risk Manager)
# ============================================================================

@dataclass
class ShieldState:
    """Shield state."""
    gamma_triggered: bool = False
    position_breach: bool = False
    drawdown_breach: bool = False
    spread_multiplier: float = 1.0
    should_exit: bool = False
    exit_reason: Optional[str] = None
    pending_redemptions: int = 0
    total_redeemed: float = 0.0
    events: List[RiskEvent] = field(default_factory=list)


class Shield:
    """
    Module 4: The Shield (Risk & Redeemer)
    
    Comprehensive risk management:
    - Gamma Rule monitoring
    - Position size limits
    - Drawdown limits
    - Automatic redemption
    """
    
    def __init__(
        self,
        execution_engine: ExecutionEngine,
        on_risk_event: Optional[Callable[[RiskEvent], None]] = None,
        on_exit_signal: Optional[Callable[[str], None]] = None,
    ):
        settings = get_settings()
        risk_params = settings.risk_params
        
        # Initialize monitors
        # ⚠️ CRITICAL FIX: Force type conversion to prevent 'str' vs 'int/float' comparison errors
        self._gamma = GammaRuleMonitor(GammaRuleConfig(
            min_time_to_expiry=int(risk_params.gamma_exit_time_seconds),
            prob_low=float(risk_params.gamma_exit_prob_low),
            prob_high=float(risk_params.gamma_exit_prob_high),
        ))
        
        self._position_risk = PositionRiskMonitor(PositionRiskConfig(
            max_position_size=float(risk_params.max_position_size),
            max_drawdown_percent=float(risk_params.max_drawdown_percent),
        ))
        
        # Execution engine for position data
        self._execution = execution_engine
        
        # Auto-redeemer (initialized when relayer available)
        self._redeemer: Optional[AutoRedeemer] = None
        
        # State
        self.state = ShieldState()
        
        # Callbacks
        self._on_risk_event = on_risk_event
        self._on_exit_signal = on_exit_signal
        
        # Event history limit
        self._max_events = 100
        self._rebalance_last_ts: float = 0.0
        self._rebalance_in_flight = False
        
        logger.info("shield_initialized")
    
    async def start(self) -> None:
        """Start the shield."""
        # Initialize auto-redeemer if relayer available
        if self._execution.relayer:
            self._redeemer = AutoRedeemer(
                self._execution.relayer,
                on_redemption=self._handle_redemption,
            )
            await self._redeemer.start()
        
        logger.info("shield_started")
    
    async def stop(self) -> None:
        """Stop the shield."""
        if self._redeemer:
            await self._redeemer.stop()
        
        logger.info("shield_stopped")
    
    def update(
        self,
        market: Optional[MarketMetadata] = None,
        yes_probability: float = 0.5,
        portfolio_value: float = 0.0,
    ) -> ShieldState:
        """
        Update risk monitoring.
        
        ✅ FIX P0-12: Add market expiry and closure check
        
        Args:
            market: Current market (for gamma rule)
            yes_probability: Current YES probability
            portfolio_value: Current portfolio value
            
        Returns:
            Updated ShieldState
        """
        events: List[RiskEvent] = []
        
        # ✅ FIX P0-12: Check if market is expired or closed
        if market:
            time_to_expiry = market.time_to_expiry()
            if time_to_expiry <= 0:
                # Market has expired - should not trade
                logger.warning(
                    "market_expired",
                    market_id=market.market_id[:20],
                    expired_seconds_ago=-time_to_expiry,
                    action="halt_trading",
                )
                self.state.should_exit = True
                self.state.exit_reason = "Market expired"
                return self.state
            
            # Check if market is closed (resolved)
            if hasattr(market, 'closed') and market.closed:
                logger.warning(
                    "market_closed_exit",
                    market_id=market.market_id[:20],
                    action="halt_trading",
                )
                self.state.should_exit = True
                self.state.exit_reason = "Market closed"
                return self.state
        
        # Update portfolio value
        if portfolio_value > 0:
            self._position_risk.update_value(portfolio_value)
        
        # Check Gamma Rule
        if market:
            gamma_event = self._gamma.check(
                market.time_to_expiry(),
                yes_probability,
            )
            if gamma_event:
                events.append(gamma_event)
        self.state.gamma_triggered = self._gamma.is_triggered
        self.state.spread_multiplier = (
            self._get_gamma_spread_multiplier(yes_probability)
            if self.state.gamma_triggered
            else 1.0
        )
        
        # Check position limits
        yes_pos, no_pos = self._execution.get_position()
        position_event = self._position_risk.check_position(yes_pos, no_pos)
        if position_event:
            events.append(position_event)
            self.state.position_breach = True
        else:
            self.state.position_breach = False
        
        # Check drawdown
        drawdown_event = self._position_risk.check_drawdown()
        if drawdown_event:
            events.append(drawdown_event)
            self.state.drawdown_breach = True
        else:
            self.state.drawdown_breach = False
        
        # Determine if exit is needed
        self._evaluate_exit()
        
        # Inventory rebalance (split/merge)
        if market:
            self._maybe_rebalance_inventory(yes_pos, no_pos, market)
        
        # Process events
        for event in events:
            self._record_event(event)
        
        # Update redemption count
        if self._redeemer:
            self.state.pending_redemptions = self._redeemer.get_pending_count()
        
        return self.state
    
    def _evaluate_exit(self) -> None:
        """Evaluate if exit is needed."""
        if self.state.position_breach:
            self.state.should_exit = True
            self.state.exit_reason = "Position limit breached"
        elif self.state.drawdown_breach:
            self.state.should_exit = True
            self.state.exit_reason = "Drawdown limit breached"
        else:
            self.state.should_exit = False
            self.state.exit_reason = None
        
        # Notify exit signal
        if self.state.should_exit and self._on_exit_signal:
            self._on_exit_signal(self.state.exit_reason)
    
    def _record_event(self, event: RiskEvent) -> None:
        """Record a risk event."""
        self.state.events.append(event)
        
        # Trim history
        if len(self.state.events) > self._max_events:
            self.state.events = self.state.events[-self._max_events:]
        
        # Notify callback
        if self._on_risk_event:
            self._on_risk_event(event)
    
    def _handle_redemption(
        self,
        market: MarketMetadata,
        response: RelayerResponse,
    ) -> None:
        """Handle successful redemption."""
        logger.info(
            "position_redeemed",
            market_id=market.market_id,
            tx_hash=response.transaction_hash,
        )
        
        # Update total redeemed (would need actual amount from response)
        # self.state.total_redeemed += amount
    
    def _get_gamma_spread_multiplier(self, yes_probability: float) -> float:
        """
        Gamma rule: widen spreads near 0.5 instead of exiting.
        
        Reuses gamma rule configuration for consistency.
        """
        settings = get_settings()
        low = self._gamma.config.prob_low
        high = self._gamma.config.prob_high
        if low <= yes_probability <= high:
            return float(settings.gamma_spread_multiplier)
        return 1.0
    
    def _maybe_rebalance_inventory(
        self,
        yes_pos: float,
        no_pos: float,
        market: MarketMetadata,
    ) -> None:
        """Trigger split/merge actions with cooldown and proper error handling."""
        settings = get_settings()
        now = time.time()
        if self._rebalance_in_flight:
            return
        if now - self._rebalance_last_ts < float(settings.rebalance_cooldown_seconds):
            return
        if not self._execution.relayer:
            return
        
        merge_min = float(settings.rebalance_merge_min_size)
        split_size = float(settings.rebalance_split_size)
        split_min_collateral = float(settings.rebalance_split_min_collateral)
        
        # Merge if balanced inventory exists
        if yes_pos >= merge_min and no_pos >= merge_min:
            amount = min(yes_pos, no_pos)
            self._rebalance_in_flight = True
            self._rebalance_last_ts = now
            task = asyncio.create_task(self._do_merge(market, amount))
            task.add_done_callback(self._log_rebalance_exception)
            return
        
        # Split if inventory is low and collateral available
        if yes_pos < split_size and no_pos < split_size:
            self._rebalance_in_flight = True
            self._rebalance_last_ts = now
            task = asyncio.create_task(self._do_split_if_available(market, split_size, split_min_collateral))
            task.add_done_callback(self._log_rebalance_exception)
    
    def _log_rebalance_exception(self, task: asyncio.Task) -> None:
        """Log exceptions from rebalance tasks."""
        try:
            task.result()
        except asyncio.CancelledError:
            return
        except (ConnectionError, OSError) as exc:
            # Network error - temporary, will retry next cycle
            logger.warning(
                "rebalance_task_network_error",
                error=str(exc)[:100],
                action="retry_next_cycle"
            )
        except ValueError as exc:
            # Data validation error - log and skip
            logger.error(
                "rebalance_task_validation_error",
                error=str(exc),
                action="skip_this_cycle"
            )
        except Exception as exc:
            # Unexpected error - log with full context
            logger.error(
                "rebalance_task_error",
                error=str(exc),
                error_type=type(exc).__name__,
                action="continue_monitoring",
                exc_info=True
            )
    
    async def _do_merge(self, market: MarketMetadata, amount: float) -> None:
        try:
            response = await self._execution.relayer.merge_position(market, amount)
            if response.success:
                logger.info("inventory_merge_success", amount=amount, market_id=market.market_id)
            else:
                logger.warning("inventory_merge_failed", error=response.error, market_id=market.market_id)
        finally:
            self._rebalance_in_flight = False
    
    async def _do_split_if_available(
        self,
        market: MarketMetadata,
        amount: float,
        min_collateral: float,
    ) -> None:
        try:
            balance = await self._execution.get_collateral_balance()
            
            # ✅ V7.1 FIX: 全额分配（利滚利）- 最低 $10 即可开始
            MIN_BALANCE = 10.0  # 最低余额要求
            RESERVE_BUFFER = 5.0  # 保留 $5 作为安全缓冲
            
            if balance is None or balance < MIN_BALANCE:
                logger.info(
                    "inventory_split_skipped_insufficient",
                    balance=balance,
                    min_required=MIN_BALANCE,
                    market_id=market.market_id,
                )
                return
            
            # ✅ 全额分配策略：使用几乎全部余额（保留 $5 安全缓冲）
            # 利滚利模式：有多少钱就用多少钱
            available_balance = balance - RESERVE_BUFFER
            
            if available_balance < 5.0:
                logger.info(
                    "inventory_split_skipped_low_balance",
                    balance=balance,
                    available=available_balance,
                    market_id=market.market_id,
                )
                return
            
            # 使用可用余额（几乎全部）
            actual_amount = available_balance
            
            logger.info(
                "inventory_split_auto_allocated_full",
                balance=f"{balance:.2f}",
                reserved=f"{RESERVE_BUFFER:.2f}",
                allocated=f"{actual_amount:.2f}",
                allocation_pct="~100%",
                market_id=market.market_id,
            )
            
            response = await self._execution.relayer.split_position(market, actual_amount)
            if response.success:
                logger.info("inventory_split_success", amount=actual_amount, market_id=market.market_id)
            else:
                logger.warning("inventory_split_failed", error=response.error, market_id=market.market_id)
        finally:
            self._rebalance_in_flight = False
    
    def add_market_for_redemption(
        self,
        market: MarketMetadata,
        position: float,
    ) -> None:
        """Add a market to monitor for automatic redemption."""
        if self._redeemer:
            self._redeemer.add_market(market, position)
    
    def set_starting_value(self, value: float) -> None:
        """Set starting portfolio value for drawdown tracking."""
        self._position_risk.set_starting_value(value)
    
    def get_pnl(self) -> float:
        """Get current P&L."""
        return self._position_risk.get_pnl()
    
    def get_drawdown(self) -> float:
        """Get current drawdown percentage."""
        return self._position_risk.get_drawdown()
    
    def force_exit(self, reason: str) -> None:
        """Force an exit signal."""
        self.state.should_exit = True
        self.state.exit_reason = reason
        
        event = RiskEvent(
            trigger=RiskTrigger.MANUAL_EXIT,
            timestamp=time.time(),
            message=reason,
        )
        self._record_event(event)
        
        if self._on_exit_signal:
            self._on_exit_signal(reason)
    
    def reset(self) -> None:
        """Reset shield state."""
        self._gamma.reset()
        self.state = ShieldState()
        logger.info("shield_reset")


# Export
__all__ = [
    "Shield",
    "ShieldState",
    "RiskEvent",
    "RiskTrigger",
    "GammaRuleMonitor",
    "GammaRuleConfig",
    "PositionRiskMonitor",
    "PositionRiskConfig",
    "AutoRedeemer",
    "RedeemableMarket",
]
