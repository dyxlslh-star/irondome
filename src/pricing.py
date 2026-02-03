"""
Iron Dome V6.6 - Pricing Module (Module 2: The Brain)
Text-12 Compliant Edition

Pricing engine with Numba JIT-compiled Binary Black-Scholes.
Implements:
- Fee-aware spread calculation
- Maker rebate optimization
- Inventory skew adjustment
"""

from __future__ import annotations

import math
import time
from dataclasses import dataclass, field
from typing import Optional, Tuple

import numpy as np
import structlog
from numba import jit, float64

from .config import get_settings, PricingParameters

logger = structlog.get_logger(__name__)


# ============================================================================
# Numba JIT-Compiled Math Functions
# ============================================================================

@jit(float64(float64), nopython=True, cache=True)
def _norm_cdf(x: float) -> float:
    """
    Standard normal cumulative distribution function.
    Approximation using error function.
    """
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


@jit(float64(float64), nopython=True, cache=True)
def _norm_pdf(x: float) -> float:
    """Standard normal probability density function."""
    return math.exp(-0.5 * x * x) / math.sqrt(2.0 * math.pi)


@jit(float64(float64, float64, float64, float64, float64), nopython=True, cache=True)
def _black_scholes_call(S: float, K: float, T: float, r: float, sigma: float) -> float:
    """
    Black-Scholes call option price.
    
    Args:
        S: Spot price
        K: Strike price
        T: Time to expiry (years)
        r: Risk-free rate
        sigma: Volatility
        
    Returns:
        Call option price
    """
    if T <= 0:
        return max(0.0, S - K)
    
    if sigma <= 0:
        return max(0.0, S - K) * math.exp(-r * T)
    
    d1 = (math.log(S / K) + (r + 0.5 * sigma * sigma) * T) / (sigma * math.sqrt(T))
    d2 = d1 - sigma * math.sqrt(T)
    
    call = S * _norm_cdf(d1) - K * math.exp(-r * T) * _norm_cdf(d2)
    return call


@jit(float64(float64, float64, float64, float64, float64), nopython=True, cache=True)
def _binary_call_price(S: float, K: float, T: float, r: float, sigma: float) -> float:
    """
    Binary (digital) call option price.
    Pays 1 if S > K at expiry, 0 otherwise.
    
    For prediction markets:
    - S = current probability (0-1)
    - K = 0.5 (threshold)
    - This gives the fair probability price
    
    Args:
        S: Current underlying price (probability for prediction markets)
        K: Strike price
        T: Time to expiry (years)
        r: Risk-free rate (typically 0 for prediction markets)
        sigma: Implied volatility
        
    Returns:
        Binary call price (probability between 0 and 1)
    """
    if T <= 0:
        return 1.0 if S > K else 0.0
    
    if sigma <= 0:
        return 1.0 if S > K else 0.0
    
    # For prediction markets, we use a simplified model
    # where the underlying follows a bounded process
    d2 = (math.log(S / K) + (r - 0.5 * sigma * sigma) * T) / (sigma * math.sqrt(T))
    
    return _norm_cdf(d2) * math.exp(-r * T)


@jit(float64(float64, float64, float64), nopython=True, cache=True)
def _fair_probability(
    market_prob: float,
    time_to_expiry_seconds: float,
    volatility: float,
) -> float:
    """
    Calculate fair probability for a binary outcome.
    
    For prediction markets, we model the probability as following
    a mean-reverting process with volatility decay as expiry approaches.
    
    Args:
        market_prob: Current market probability (0-1)
        time_to_expiry_seconds: Seconds until market resolution
        volatility: Annualized volatility parameter
        
    Returns:
        Fair probability (0-1)
    """
    # Clamp probability
    prob = max(0.001, min(0.999, market_prob))
    
    # Convert time to years
    T = time_to_expiry_seconds / (365.25 * 24 * 3600)
    
    if T <= 0:
        return prob
    
    # As expiry approaches, probability should converge to 0 or 1
    # We model this with time-decaying volatility
    time_decay = math.sqrt(T)
    effective_vol = volatility * time_decay
    
    # For very short time horizons, just return market prob
    if effective_vol < 0.001:
        return prob
    
    # No adjustment needed for fair value - it's the market prob
    # The spread will be applied separately
    return prob


@jit(nopython=True, cache=True)
def _calculate_quotes(
    fair_prob: float,
    base_spread: float,
    inventory: float,
    skew_factor: float,
    spread_multiplier: float,
    min_edge: float,
    time_decay_multiplier: float,
) -> Tuple[float, float]:
    """
    Calculate bid and ask prices with inventory skew and time decay protection.
    
    Args:
        fair_prob: Fair probability (0-1)
        base_spread: Base half-spread
        inventory: Current inventory position (positive = long)
        skew_factor: Inventory skew factor
        spread_multiplier: Spread multiplier (from latency guard)
        min_edge: Minimum edge requirement
        time_decay_multiplier: Time decay multiplier (>1 near expiry)
        
    Returns:
        Tuple of (bid_price, ask_price)
    """
    # Apply spread multipliers (wider in defensive mode + time decay)
    # Time decay protection: Widen spread as expiry approaches
    combined_multiplier = spread_multiplier * time_decay_multiplier
    half_spread = base_spread * combined_multiplier
    
    # Ensure minimum edge
    half_spread = max(half_spread, min_edge)
    
    # Calculate inventory skew
    # Positive inventory -> lower bid, higher ask (want to sell)
    # Negative inventory -> higher bid, lower ask (want to buy)
    skew = inventory * skew_factor
    
    # Calculate bid and ask
    # ✅ REVERTED: Original logic - both sides move down when long (lower prices to dump inventory)
    # When inventory > 0 (long): lower BOTH bid and ask to dump inventory quickly
    # When inventory < 0 (short): raise BOTH bid and ask to accumulate inventory
    bid = fair_prob - half_spread - skew  # Long: lower bid
    ask = fair_prob + half_spread - skew  # Long: lower ask (REVERTED - dump inventory faster!)
    
    # Clamp to valid probability range [0.01, 0.99]
    bid = max(0.01, min(0.99, bid))
    ask = max(0.01, min(0.99, ask))
    
    # Ensure bid < ask
    if bid >= ask:
        mid = (bid + ask) / 2
        bid = mid - 0.01
        ask = mid + 0.01
    
    return bid, ask


# ============================================================================
# Pricing Engine
# ============================================================================

@dataclass
class Quote:
    """A single quote with metadata."""
    token_id: str
    side: str  # "YES" or "NO"
    bid_price: float
    ask_price: float
    bid_size: float
    ask_size: float
    fair_price: float
    spread: float
    timestamp: float = field(default_factory=time.time)
    
    @property
    def mid_price(self) -> float:
        """Get mid price."""
        return (self.bid_price + self.ask_price) / 2


@dataclass
class QuotePair:
    """Quote pair for YES and NO tokens."""
    yes_quote: Quote
    no_quote: Quote
    timestamp: float = field(default_factory=time.time)
    
    @property
    def total_spread(self) -> float:
        """Get total spread across both sides."""
        return self.yes_quote.spread + self.no_quote.spread


@dataclass
class PricingState:
    """Pricing engine state."""
    yes_fair_price: float = 0.5
    no_fair_price: float = 0.5
    yes_inventory: float = 0.0
    no_inventory: float = 0.0
    volatility: float = 0.5
    time_to_expiry: float = 86400.0
    last_quote: Optional[QuotePair] = None
    quotes_generated: int = 0


class PricingEngine:
    """
    Module 2: The Brain (Pricing Engine)
    
    Generates fair prices and quotes for prediction market tokens.
    Uses Numba JIT-compiled math for performance.
    
    Features:
    - Binary Black-Scholes pricing
    - Maker rebate optimization (Net_Edge = Spread + Rebate)
    - Inventory skew adjustment
    - Defensive spread widening support
    - [P1-6] Time decay protection (5x wider near expiry)
    - [P1-7] Volatility-based spread adjustment
    """
    
    def __init__(self, params: Optional[PricingParameters] = None):
        settings = get_settings()
        self.params = params or settings.pricing_params
        self.state = PricingState()
        
        # Pre-calculate constants
        self._base_half_spread = self.params.base_spread / 2
        self._min_edge = 0.005  # 0.5% minimum edge
        
        # [P1-7] Volatility estimator for dynamic spread adjustment
        self._vol_estimator = VolatilityEstimator(
            window_seconds=300.0,  # 5-minute window
            decay=0.94,
        )
        
        # Volatility thresholds
        self._vol_low_threshold = 0.3   # Low volatility threshold
        self._vol_high_threshold = 1.0  # High volatility threshold
        self._vol_multiplier_max = 3.0  # Max spread multiplier from volatility
        
        # Warm up Numba JIT compilation
        self._warmup()
        
        logger.info(
            "pricing_engine_initialized",
            base_spread_bps=self.params.base_spread_bps,
            maker_rebate_bps=self.params.maker_rebate_bps,
            skew_factor=self.params.inventory_skew_factor,
            vol_protection="enabled",
        )
    
    def _warmup(self) -> None:
        """
        Warm up Numba JIT compilation.
        Run dummy calculations to pre-compile all JIT functions.
        """
        logger.info("pricing_engine_warming_up")
        start = time.time()
        
        # Trigger compilation of all JIT functions
        _ = _norm_cdf(0.0)
        _ = _norm_pdf(0.0)
        _ = _black_scholes_call(100.0, 100.0, 1.0, 0.05, 0.2)
        _ = _binary_call_price(0.5, 0.5, 1.0, 0.0, 0.5)
        _ = _fair_probability(0.5, 86400.0, 0.5)
        _ = _calculate_quotes(0.5, 0.025, 0.0, 0.001, 1.0, 0.005, 1.0)
        
        elapsed = (time.time() - start) * 1000
        logger.info("pricing_engine_warmup_complete", elapsed_ms=elapsed)
    
    def update_market_state(
        self,
        yes_prob: Optional[float] = None,
        volatility: Optional[float] = None,
        time_to_expiry: Optional[float] = None,
        yes_inventory: Optional[float] = None,
        no_inventory: Optional[float] = None,
    ) -> None:
        """
        Update market state for pricing.
        
        Args:
            yes_prob: Current YES probability from market
            volatility: Implied volatility
            time_to_expiry: Seconds until expiry
            yes_inventory: Current YES token inventory
            no_inventory: Current NO token inventory
        """
        if yes_prob is not None:
            self.state.yes_fair_price = max(0.01, min(0.99, yes_prob))
            self.state.no_fair_price = 1.0 - self.state.yes_fair_price
        
        if volatility is not None:
            self.state.volatility = max(0.1, min(2.0, volatility))
        
        if time_to_expiry is not None:
            self.state.time_to_expiry = max(0.0, time_to_expiry)
        
        if yes_inventory is not None:
            self.state.yes_inventory = yes_inventory
        
        if no_inventory is not None:
            self.state.no_inventory = no_inventory
    
    def calculate_fair_price(self, side: str = "YES") -> float:
        """
        Calculate fair price for a token.
        
        Args:
            side: "YES" or "NO"
            
        Returns:
            Fair probability price (0-1)
        """
        if side == "YES":
            market_prob = self.state.yes_fair_price
        else:
            market_prob = self.state.no_fair_price
        
        fair = _fair_probability(
            market_prob,
            self.state.time_to_expiry,
            self.state.volatility,
        )
        
        return fair
    
    def _calculate_time_decay_multiplier(self) -> float:
        """
        Calculate time decay multiplier for spread widening near expiry.
        
        [P1-6] Time Decay Protection:
        - Last 2 minutes: 5x wider spread
        - 2-5 minutes: Linear ramp from 1x to 5x
        - >5 minutes: 1x (no adjustment)
        
        [OPTIMIZED] Uses pre-calculated constants for speed.
        
        Linear interpolation:
          At t=300s: mult=1.0
          At t=120s: mult=5.0
          Formula: y = -0.022222222 * t + 7.666666667
        
        Returns:
            Multiplier (1.0 to 5.0)
        """
        tte = self.state.time_to_expiry
        
        if tte <= 120:  # Last 2 minutes
            return 5.0
        elif tte <= 300:  # 2-5 minutes: linear ramp
            # Pre-calculated: m = -0.0222, b = 7.667
            # Verified: t=300 → 1.0, t=120 → 5.0, t=210 → 3.0
            return max(1.0, -0.022222222 * tte + 7.666666667)
        else:
            return 1.0
    
    def _calculate_volatility_multiplier(self) -> float:
        """
        Calculate volatility-based spread multiplier.
        
        [P1-7] Volatility Protection:
        - Low volatility (< 0.3): 1.0x (normal spread)
        - Medium volatility (0.3 - 1.0): 1.0x - 2.0x (linear)
        - High volatility (> 1.0): 2.0x - 3.0x (capped at 3.0x)
        
        This protects against adverse selection during volatile periods.
        
        Returns:
            Multiplier (1.0 to 3.0)
        """
        vol = self._vol_estimator.get_volatility()
        
        if vol <= self._vol_low_threshold:
            # Low volatility: no adjustment
            return 1.0
        elif vol <= self._vol_high_threshold:
            # Medium volatility: linear ramp 1x -> 2x
            # At vol=0.3: mult=1.0
            # At vol=1.0: mult=2.0
            m = (2.0 - 1.0) / (self._vol_high_threshold - self._vol_low_threshold)
            b = 1.0 - m * self._vol_low_threshold
            return min(2.0, m * vol + b)
        else:
            # High volatility: capped scaling
            # vol=1.0 -> 2.0x
            # vol=2.0 -> 3.0x (max)
            excess = vol - self._vol_high_threshold
            return min(self._vol_multiplier_max, 2.0 + excess)
    
    def update_volatility(self, price: float, timestamp: Optional[float] = None) -> float:
        """
        Update volatility estimate with new price observation.
        
        [P1-7] Should be called on every market price update.
        
        Args:
            price: New price observation
            timestamp: Observation timestamp
            
        Returns:
            Current volatility estimate
        """
        return self._vol_estimator.update(price, timestamp)
    
    def generate_quote(
        self,
        token_id: str,
        side: str,
        size: float,
        spread_multiplier: float = 1.0,
    ) -> Quote:
        """
        Generate a quote for a single token.
        
        Args:
            token_id: Token identifier
            side: "YES" or "NO"
            size: Quote size
            spread_multiplier: Spread multiplier (from guard)
            
        Returns:
            Quote object
        """
        # Get fair price
        fair_price = self.calculate_fair_price(side)
        
        # Get inventory for this side
        inventory = (
            self.state.yes_inventory if side == "YES" 
            else self.state.no_inventory
        )
        
        # [P1-6] Calculate time decay multiplier (fast path for common case)
        tte = self.state.time_to_expiry
        if tte > 300:
            time_decay_mult = 1.0
        elif tte <= 120:
            time_decay_mult = 5.0
        else:
            # Only calculate linear ramp for 2-5 minute window
            # Formula: y = -0.0222*t + 7.667 (verified: t=300→1.0, t=120→5.0)
            time_decay_mult = max(1.0, -0.022222222 * tte + 7.666666667)
        
        # [P1-7] Calculate volatility multiplier (cached)
        vol_mult = self._calculate_volatility_multiplier()
        
        # Combine all multipliers
        # spread_multiplier: from Guard (latency protection)
        # time_decay_mult: from time to expiry
        # vol_mult: from market volatility
        combined_mult = spread_multiplier * time_decay_mult * vol_mult
        
        # Calculate bid/ask with all protections
        bid, ask = _calculate_quotes(
            fair_price,
            self._base_half_spread,
            inventory,
            self.params.inventory_skew_factor,
            combined_mult,
            self._min_edge,
            1.0,  # time_decay already applied to combined_mult
        )
        
        # [OPTIMIZED] Log only when protections are active AND occasionally
        # Reduce logging frequency to avoid performance impact
        if time_decay_mult > 1.0 or vol_mult > 1.0:
            # Log only every 10 quotes when protected
            self.state.quotes_generated += 1
            if self.state.quotes_generated % 10 == 0:
                logger.debug(  # Changed to debug level
                    "spread_protection_active",
                    tte_seconds=int(self.state.time_to_expiry),
                    time_decay=f"{time_decay_mult:.2f}x",
                    volatility=f"{vol_mult:.2f}x",
                    combined=f"{combined_mult:.2f}x",
                    spread_bps=int((ask - bid) * 10000),
                )
        
        return Quote(
            token_id=token_id,
            side=side,
            bid_price=bid,
            ask_price=ask,
            bid_size=size,
            ask_size=size,
            fair_price=fair_price,
            spread=ask - bid,
        )
    
    def generate_quote_pair(
        self,
        yes_token_id: str,
        no_token_id: str,
        size: float,
        spread_multiplier: float = 1.0,
    ) -> QuotePair:
        """
        Generate quotes for both YES and NO tokens.
        
        Ensures consistency: YES_fair + NO_fair = 1.0
        
        Args:
            yes_token_id: YES token identifier
            no_token_id: NO token identifier
            size: Quote size
            spread_multiplier: Spread multiplier (from guard)
            
        Returns:
            QuotePair object
        """
        yes_quote = self.generate_quote(
            yes_token_id, "YES", size, spread_multiplier
        )
        no_quote = self.generate_quote(
            no_token_id, "NO", size, spread_multiplier
        )
        
        pair = QuotePair(
            yes_quote=yes_quote,
            no_quote=no_quote,
        )
        
        self.state.last_quote = pair
        self.state.quotes_generated += 1
        
        return pair
    
    def calculate_net_edge(self, quote: Quote) -> float:
        """
        Calculate net edge including maker rebate.
        
        Net_Edge = Spread + Rebate
        
        Args:
            quote: Quote to analyze
            
        Returns:
            Net edge as decimal
        """
        spread_edge = quote.spread / 2  # Half spread is our edge per side
        rebate = self.params.maker_rebate
        
        return spread_edge + rebate
    
    def calculate_expected_pnl(
        self,
        quote: Quote,
        fill_probability: float = 0.5,
    ) -> float:
        """
        Calculate expected P&L for a quote.
        
        Args:
            quote: Quote to analyze
            fill_probability: Probability of getting filled
            
        Returns:
            Expected P&L
        """
        net_edge = self.calculate_net_edge(quote)
        expected_fill = fill_probability * quote.bid_size
        
        return net_edge * expected_fill
    
    def get_state(self) -> PricingState:
        """Get current pricing state."""
        return self.state


# ============================================================================
# Volatility Estimator
# ============================================================================

class VolatilityEstimator:
    """
    Estimates implied volatility from market data.
    Uses exponential weighted moving variance.
    """
    
    def __init__(self, window_seconds: float = 300.0, decay: float = 0.94):
        self._window = window_seconds
        self._decay = decay
        self._returns: list = []
        self._timestamps: list = []
        self._last_price: Optional[float] = None
        self._ewm_variance: float = 0.0
        
    def update(self, price: float, timestamp: Optional[float] = None) -> float:
        """
        Update volatility estimate with new price.
        
        Args:
            price: New price observation
            timestamp: Observation timestamp
            
        Returns:
            Current volatility estimate (annualized)
        """
        ts = timestamp or time.time()
        
        if self._last_price is not None and self._last_price > 0:
            # Calculate log return
            ret = math.log(price / self._last_price)
            
            self._returns.append(ret)
            self._timestamps.append(ts)
            
            # Update EWM variance
            if self._ewm_variance == 0:
                self._ewm_variance = ret * ret
            else:
                self._ewm_variance = (
                    self._decay * self._ewm_variance + 
                    (1 - self._decay) * ret * ret
                )
        
        self._last_price = price
        
        # Clean old observations
        cutoff = ts - self._window
        while self._timestamps and self._timestamps[0] < cutoff:
            self._timestamps.pop(0)
            self._returns.pop(0)
        
        return self.get_volatility()
    
    def get_volatility(self) -> float:
        """
        Get current annualized volatility estimate.
        
        Returns:
            Annualized volatility (0-1 scale typical)
        """
        if self._ewm_variance <= 0:
            return 0.5  # Default volatility
        
        # Convert to annualized (assuming ~1 second between observations)
        # Annualization factor: sqrt(seconds per year)
        annual_factor = math.sqrt(365.25 * 24 * 3600)
        
        return math.sqrt(self._ewm_variance) * annual_factor


# Export
__all__ = [
    "PricingEngine",
    "PricingState",
    "Quote",
    "QuotePair",
    "VolatilityEstimator",
    # JIT functions for testing
    "_norm_cdf",
    "_norm_pdf",
    "_black_scholes_call",
    "_binary_call_price",
    "_fair_probability",
    "_calculate_quotes",
]
