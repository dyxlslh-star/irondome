"""
Iron Dome V6.6 - Guard Module (Module 1.8: Oracle Guard / APS)
Text-12 Compliant Edition

Adaptive Protection System with three defense layers:
- Layer 1: Velocity Guard (price movement detection)
- Layer 2: Vampire Guard (arbitrage detection)
- Layer 3: Adaptive Latency Guard (network condition)
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import Callable, Dict, List, Optional, Tuple

import structlog

from .config import get_settings, OperationMode, LatencyThresholds

logger = structlog.get_logger(__name__)


# ============================================================================
# Guard Events
# ============================================================================

class GuardTrigger(Enum):
    """Types of guard triggers."""
    VELOCITY = auto()      # Price moving too fast
    VAMPIRE = auto()       # Arbitrage condition detected
    LATENCY_CRITICAL = auto()   # > 200ms latency
    LATENCY_DEFENSIVE = auto()  # 50-200ms latency
    MANUAL = auto()        # Manual halt


@dataclass
class GuardEvent:
    """Guard trigger event."""
    trigger: GuardTrigger
    timestamp: float
    message: str
    data: Dict = field(default_factory=dict)
    
    def __str__(self) -> str:
        return f"[{self.trigger.name}] {self.message}"


# ============================================================================
# Layer 1: Velocity Guard
# ============================================================================

@dataclass
class VelocityGuardConfig:
    """Velocity guard configuration."""
    # Price velocity threshold (price change per second)
    velocity_threshold: float = 100.0  # $100/second
    
    # Cooldown after trigger
    cooldown_seconds: float = 5.0
    
    # Minimum samples for velocity calculation
    min_samples: int = 3


class VelocityGuard:
    """
    Layer 1: Velocity Guard
    
    Locks quoting if price delta exceeds threshold.
    Protects against adverse selection during fast markets.
    """
    
    def __init__(self, config: Optional[VelocityGuardConfig] = None):
        self.config = config or VelocityGuardConfig()
        self._triggered = False
        self._trigger_time: float = 0.0
        self._last_velocity: float = 0.0
        
        logger.info(
            "velocity_guard_initialized",
            threshold=self.config.velocity_threshold,
            cooldown=self.config.cooldown_seconds,
        )
    
    def check(self, price_velocity: float) -> Optional[GuardEvent]:
        """
        Check if velocity exceeds threshold.
        
        Args:
            price_velocity: Current price velocity (price change per second)
            
        Returns:
            GuardEvent if triggered, None otherwise
        """
        self._last_velocity = price_velocity
        now = time.time()
        
        # Check cooldown - 冷却期间不返回事件，避免消息刷屏
        if self._triggered:
            if now - self._trigger_time < self.config.cooldown_seconds:
                # 冷却中，静默返回 None，不发送 Telegram 消息
                return None
            else:
                self._triggered = False
        
        # Check velocity threshold
        abs_velocity = abs(price_velocity)
        if abs_velocity > self.config.velocity_threshold:
            self._triggered = True
            self._trigger_time = now
            
            logger.warning(
                "velocity_guard_triggered",
                velocity=price_velocity,
                threshold=self.config.velocity_threshold,
            )
            
            return GuardEvent(
                trigger=GuardTrigger.VELOCITY,
                timestamp=now,
                message=f"⚡ 速度守卫触发：价格变动速度 {abs_velocity:.2f}$/秒 超过阈值 {self.config.velocity_threshold}$/秒",
                data={"velocity": price_velocity, "threshold": self.config.velocity_threshold},
            )
        
        return None
    
    def reset(self) -> None:
        """Reset the guard state."""
        self._triggered = False
        self._trigger_time = 0.0
    
    @property
    def is_triggered(self) -> bool:
        """Check if guard is currently triggered."""
        if not self._triggered:
            return False
        return time.time() - self._trigger_time < self.config.cooldown_seconds


# ============================================================================
# Layer 2: Vampire Guard
# ============================================================================

@dataclass
class VampireGuardConfig:
    """Vampire guard configuration."""
    # Polymarket fee (maker + taker combined estimate)
    platform_fee: float = 0.02  # 2%
    
    # Safety margin
    # ✅ FIX: Increased margin to reduce false positives in volatile markets
    margin: float = 0.005  # 0.5% (was 0.1%) - allows more breathing room


class VampireGuard:
    """
    Layer 2: Vampire Guard
    
    Detects arbitrage condition where:
    Bid(YES) + Bid(NO) > (1.0 - Fee)
    
    This indicates toxic flow or manipulation attempt.
    """
    
    def __init__(self, config: Optional[VampireGuardConfig] = None):
        self.config = config or VampireGuardConfig()
        self._triggered = False
        self._last_check: Dict = {}
        
        # ✅ V7.2: Dual-threshold for spread widening strategy
        # Enter wide spreads: combined_bid > 0.99 (extreme competition)
        # Exit to normal spreads: combined_bid < 0.98 (market recovers)
        self._threshold_enter = 0.99  # Red zone: widen spreads 3-5x
        self._threshold_exit = 0.98   # Green zone: return to normal spreads
        
        # ✅ FIX: Alert cooldown to prevent log flooding
        self._last_trigger_log_time = 0.0
        self._trigger_cooldown = 30.0  # Log once per 30 seconds
        
        logger.info(
            "vampire_guard_initialized",
            threshold_enter=self._threshold_enter,
            threshold_exit=self._threshold_exit,
            note="V7.2 Spread Widening Strategy: 3-5x spread in red zone (>0.99), normal in green (<0.98)"
        )
    
    def check(
        self,
        yes_bid: float,
        no_bid: float,
    ) -> Optional[GuardEvent]:
        """
        Check for vampire arbitrage condition with dual-threshold.
        
        V7.2 Spread Widening Strategy:
        - combined > 0.99: Widen spreads 3-5x (red zone)
        - combined < 0.98: Normal spreads (green zone)
        - 0.98-0.99: Maintain current state (hysteresis)
        
        Args:
            yes_bid: Best bid price for YES token (0-1)
            no_bid: Best bid price for NO token (0-1)
            
        Returns:
            GuardEvent if triggered, None otherwise
        """
        now = time.time()
        combined = yes_bid + no_bid
        
        self._last_check = {
            "yes_bid": yes_bid,
            "no_bid": no_bid,
            "combined": combined,
            "threshold_enter": self._threshold_enter,
            "threshold_exit": self._threshold_exit,
        }
        
        # ✅ V7.2: Dual-threshold logic with hysteresis
        if combined > self._threshold_enter:
            # Red zone: Enter/maintain wide spreads
            was_triggered = self._triggered
            self._triggered = True
            
            # ✅ FIX: Only log if cooldown period has passed
            should_log = (now - self._last_trigger_log_time) > self._trigger_cooldown
            if should_log:
                spread_mult = self.get_spread_multiplier()
                logger.warning(
                    "vampire_guard_triggered" if not was_triggered else "vampire_guard_active",
                    yes_bid=yes_bid,
                    no_bid=no_bid,
                    combined=combined,
                    threshold=self._threshold_enter,
                    strategy="Spread_Widening",
                    spread_multiplier=f"{spread_mult}x",
                )
                self._last_trigger_log_time = now
            
            return GuardEvent(
                trigger=GuardTrigger.VAMPIRE,
                timestamp=now,
                message=f"🧛 吸血鬼守卫触发：Bid(YES){yes_bid:.4f} + Bid(NO){no_bid:.4f} = {combined:.4f} > {self._threshold_enter:.4f} → 扩大价差 {self.get_spread_multiplier()}x",
                data=self._last_check,
            )
        
        elif combined < self._threshold_exit:
            # Green zone: Return to normal spreads
            if self._triggered:
                logger.info(
                    "vampire_guard_recovered",
                    yes_bid=yes_bid,
                    no_bid=no_bid,
                    combined=combined,
                    threshold=self._threshold_exit,
                    strategy="Normal_Spreads",
                )
            self._triggered = False
            return None
        
        else:
            # Hysteresis zone (0.98-0.99): Maintain current state
            # If already triggered, maintain wider spreads
            # If not triggered, maintain normal spreads
            if self._triggered:
                return GuardEvent(
                    trigger=GuardTrigger.VAMPIRE,
                    timestamp=now,
                    message=f"🧛 吸血鬼守卫维持：combined={combined:.4f} (hysteresis) → {self.get_spread_multiplier()}x 价差",
                    data=self._last_check,
                )
            return None
    
    def reset(self) -> None:
        """Reset the guard state."""
        self._triggered = False
    
    @property
    def is_triggered(self) -> bool:
        """Check if guard is currently triggered."""
        return self._triggered
    
    def get_spread_multiplier(self) -> float:
        """
        获取价差调整倍数（替代 ASK-Only 模式）
        
        V7.2 策略：根据市场拥挤程度扩大价差
        - combined >= 1.00: 5x 价差（极端保护）
        - combined >= 0.99: 3x 价差（强保护）
        - combined < 0.99: 1.0x 价差（正常）
        
        Returns:
            价差倍数（1.0-5.0）
        """
        if not self._triggered:
            return 1.0
        
        combined = self._last_check.get("combined", 0.0)
        
        if combined >= 1.00:
            return 5.0  # 极端拥挤 → 5x 价差
        elif combined >= 0.99:
            return 3.0  # 拥挤 → 3x 价差
        else:
            return 1.5  # 轻度拥挤 → 1.5x 价差


# ============================================================================
# Layer 3: Adaptive Latency Guard
# ============================================================================

@dataclass
class LatencyGuardConfig:
    """Latency guard configuration."""
    # Latency thresholds (milliseconds)
    critical_ms: float = 200.0   # HALT above this
    defensive_ms: float = 60.0   # Widen spreads above this
    
    # Spread widening factor in defensive mode
    defensive_spread_multiplier: float = 2.0
    
    # Smoothing factor for latency (EMA)
    smoothing_factor: float = 0.15


class LatencyGuard:
    """
    Layer 3: Adaptive Latency Guard
    
    Monitors network latency and adjusts operation mode:
    - <= 50ms: Normal Mode (full trading)
    - 50-200ms: Defensive Mode (widened spreads)
    - > 200ms: HALT (critical lag, stop quoting)
    
    Uses Deribit timestamp as primary latency signal.
    """
    
    def __init__(self, config: Optional[LatencyGuardConfig] = None):
        self.config = config or LatencyGuardConfig()
        self._current_mode = OperationMode.NORMAL
        self._smoothed_latency: float = 0.0
        self._raw_latency: float = 0.0
        self._last_update: float = 0.0
        
        logger.info(
            "latency_guard_initialized",
            critical_ms=self.config.critical_ms,
            defensive_ms=self.config.defensive_ms,
        )
    
    def update(self, latency_ms: float) -> Tuple[OperationMode, Optional[GuardEvent]]:
        """
        Update latency measurement and determine operation mode.
        
        Args:
            latency_ms: Current latency in milliseconds
            
        Returns:
            Tuple of (operation_mode, optional_guard_event)
        """
        now = time.time()
        self._raw_latency = latency_ms
        self._last_update = now
        
        # Apply exponential moving average smoothing
        if self._smoothed_latency == 0:
            self._smoothed_latency = latency_ms
        else:
            alpha = self.config.smoothing_factor
            self._smoothed_latency = alpha * latency_ms + (1 - alpha) * self._smoothed_latency
        
        # Determine operation mode
        old_mode = self._current_mode
        
        if self._smoothed_latency > self.config.critical_ms:
            self._current_mode = OperationMode.HALTED
        elif self._smoothed_latency > self.config.defensive_ms:
            self._current_mode = OperationMode.DEFENSIVE
        else:
            self._current_mode = OperationMode.NORMAL
        
        # [V6.6.2++] Log latency snapshot for analytics (every 10 updates)
        if not hasattr(self, '_latency_log_counter'):
            self._latency_log_counter = 0
        self._latency_log_counter += 1
        if self._latency_log_counter % 10 == 0:
            logger.debug(
                "latency_snapshot",
                raw_ms=f"{latency_ms:.1f}",
                smoothed_ms=f"{self._smoothed_latency:.1f}",
                mode=self._current_mode.name,  # Use .name instead of .value for readable logs
            )
        
        # Generate event on mode change
        event = None
        if old_mode != self._current_mode:
            if self._current_mode == OperationMode.HALTED:
                event = GuardEvent(
                    trigger=GuardTrigger.LATENCY_CRITICAL,
                    timestamp=now,
                    message=f"🚨 严重延迟：{self._smoothed_latency:.1f}ms > {self.config.critical_ms}ms - 紧急停止所有交易",
                    data={
                        "raw_latency": latency_ms,
                        "smoothed_latency": self._smoothed_latency,
                        "threshold": self.config.critical_ms,
                    },
                )
                logger.error(
                    "latency_guard_halt",
                    smoothed_latency=self._smoothed_latency,
                    threshold=self.config.critical_ms,
                )
            elif self._current_mode == OperationMode.DEFENSIVE:
                event = GuardEvent(
                    trigger=GuardTrigger.LATENCY_DEFENSIVE,
                    timestamp=now,
                    message=f"⚠️ 防守模式：延迟 {self._smoothed_latency:.1f}ms > {self.config.defensive_ms}ms - 扩大点差",
                    data={
                        "raw_latency": latency_ms,
                        "smoothed_latency": self._smoothed_latency,
                        "threshold": self.config.defensive_ms,
                        "spread_multiplier": self.config.defensive_spread_multiplier,
                    },
                )
                logger.warning(
                    "latency_guard_defensive",
                    smoothed_latency=self._smoothed_latency,
                    threshold=self.config.defensive_ms,
                )
            else:
                logger.info(
                    "latency_guard_normal",
                    smoothed_latency=self._smoothed_latency,
                )
        
        return self._current_mode, event
    
    def get_spread_multiplier(self) -> float:
        """Get spread multiplier based on current mode."""
        if self._current_mode == OperationMode.DEFENSIVE:
            return self.config.defensive_spread_multiplier
        return 1.0
    
    @property
    def current_mode(self) -> OperationMode:
        """Get current operation mode."""
        return self._current_mode
    
    @property
    def smoothed_latency(self) -> float:
        """Get smoothed latency value."""
        return self._smoothed_latency
    
    def reset(self) -> None:
        """Reset the guard state."""
        self._current_mode = OperationMode.NORMAL
        self._smoothed_latency = 0.0


# ============================================================================
# Combined Oracle Guard (APS)
# ============================================================================

@dataclass
class OracleGuardState:
    """Combined guard state."""
    operation_mode: OperationMode = OperationMode.NORMAL
    velocity_triggered: bool = False
    vampire_triggered: bool = False
    latency_ms: float = 0.0
    spread_multiplier: float = 1.0
    should_quote: bool = True
    halt_reason: Optional[str] = None  # Added for Telegram button compatibility
    last_event: Optional[GuardEvent] = None
    event_history: List[GuardEvent] = field(default_factory=list)


class OracleGuard:
    """
    Module 1.8: The Oracle Guard (APS - Adaptive Protection System)
    
    Combines all three defense layers:
    - Layer 1 (Velocity): Fast market protection
    - Layer 2 (Vampire): Arbitrage/manipulation detection
    - Layer 3 (Adaptive Latency): Network condition adaptation
    
    Determines if quoting should continue and at what spread.
    """
    
    def __init__(
        self,
        on_guard_event: Optional[Callable[[GuardEvent], None]] = None,
        velocity_config: Optional[VelocityGuardConfig] = None,
        vampire_config: Optional[VampireGuardConfig] = None,
        latency_config: Optional[LatencyGuardConfig] = None,
    ):
        settings = get_settings()
        
        # Initialize guard layers with settings
        self._velocity = VelocityGuard(velocity_config or VelocityGuardConfig(
            velocity_threshold=float(settings.velocity_threshold),
        ))
        self._vampire = VampireGuard(vampire_config)
        self._latency = LatencyGuard(latency_config or LatencyGuardConfig(
            critical_ms=float(settings.latency_critical_ms),
            defensive_ms=float(settings.latency_defensive_ms),
        ))
        
        # State
        self.state = OracleGuardState()
        self._manual_halt = False
        
        # Callback
        self._on_guard_event = on_guard_event
        
        # Event history limit
        self._max_history = 100
        
        logger.info("oracle_guard_initialized")
    
    def update(
        self,
        price_velocity: float = 0.0,
        yes_bid: float = 0.0,
        no_bid: float = 0.0,
        latency_ms: float = 0.0,
    ) -> OracleGuardState:
        """
        Update all guard layers and determine trading state.
        
        Args:
            price_velocity: Current price velocity (from MarketDataManager)
            yes_bid: Best bid for YES token
            no_bid: Best bid for NO token
            latency_ms: Current Deribit latency
            
        Returns:
            Updated OracleGuardState
        """
        events: List[GuardEvent] = []
        
        # Layer 1: Velocity Guard
        velocity_event = self._velocity.check(price_velocity)
        if velocity_event:
            events.append(velocity_event)
        self.state.velocity_triggered = self._velocity.is_triggered
        
        # Layer 2: Vampire Guard
        if yes_bid > 0 and no_bid > 0:
            vampire_event = self._vampire.check(yes_bid, no_bid)
            if vampire_event:
                events.append(vampire_event)
        self.state.vampire_triggered = self._vampire.is_triggered
        
        # ✅ V7.2: Vampire triggered → Spread widening (not ASK-Only)
        # Use VampireGuard.get_spread_multiplier() for dynamic spread adjustment
        
        # Layer 3: Latency Guard
        mode, latency_event = self._latency.update(latency_ms)
        if latency_event:
            events.append(latency_event)
        self.state.operation_mode = mode
        self.state.latency_ms = self._latency.smoothed_latency
        self.state.spread_multiplier = self._latency.get_spread_multiplier()
        
        # Determine if we should quote
        self.state.should_quote = self._should_quote()
        
        # Process events
        for event in events:
            self._record_event(event)
        
        return self.state
    
    def _should_quote(self) -> bool:
        """Determine if quoting should continue."""
        # Manual halt overrides everything
        if self._manual_halt:
            return False
        
        # Critical latency = no quoting
        if self.state.operation_mode == OperationMode.HALTED:
            return False
        
        # Velocity triggered = no quoting (cooling down)
        if self.state.velocity_triggered:
            return False
        
        # ✅ V7.2 CHANGE: Vampire triggered → Spread widening (not halt)
        # We continue dual-sided quoting with wider spreads via VampireGuard.get_spread_multiplier()
        # This maintains market maker compliance while protecting against arbitrage
        
        return True
    
    def _record_event(self, event: GuardEvent) -> None:
        """Record a guard event."""
        self.state.last_event = event
        self.state.event_history.append(event)
        
        # Trim history
        if len(self.state.event_history) > self._max_history:
            self.state.event_history = self.state.event_history[-self._max_history:]
        
        # Notify callback
        if self._on_guard_event:
            self._on_guard_event(event)
    
    def halt(self, reason: str = "Manual halt") -> None:
        """Manually halt trading."""
        self._manual_halt = True
        self.state.should_quote = False
        self.state.halt_reason = reason  # Store reason for Telegram display
        
        event = GuardEvent(
            trigger=GuardTrigger.MANUAL,
            timestamp=time.time(),
            message=reason,
        )
        self._record_event(event)
        
        logger.warning("oracle_guard_manual_halt", reason=reason)
    
    def resume(self) -> None:
        """Resume trading after manual halt."""
        self._manual_halt = False
        self.state.halt_reason = None  # Clear halt reason on resume
        logger.info("oracle_guard_resumed")
    
    def reset_all(self) -> None:
        """Reset all guard states."""
        self._velocity.reset()
        self._vampire.reset()
        self._latency.reset()
        self._manual_halt = False
        self.state = OracleGuardState()
        logger.info("oracle_guard_reset")
    
    def get_state(self) -> OracleGuardState:
        """Get current guard state."""
        return self.state
    
    def get_recent_events(self, count: int = 10) -> List[GuardEvent]:
        """Get recent guard events."""
        return self.state.event_history[-count:]


# Export
__all__ = [
    "OracleGuard",
    "OracleGuardState",
    "GuardEvent",
    "GuardTrigger",
    "VelocityGuard",
    "VelocityGuardConfig",
    "VampireGuard",
    "VampireGuardConfig",
    "LatencyGuard",
    "LatencyGuardConfig",
]
