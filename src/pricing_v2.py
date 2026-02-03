"""
Iron Dome V6.7 - Pricing Module V2 (Phase 2 Upgrade)
GodsEye 2.0 + Advanced Pricing Edition

新增特性：
1. Fee Curve Weighted Rebate - 动态返佣计算
2. Gamma Zone Volatility Adjustment - ATM + 时间因子
3. Zone-Based Pricing - 分区定价策略
4. Enhanced Monitoring - 完整的指标追踪
"""

from __future__ import annotations

import math
import time
from dataclasses import dataclass, field
from typing import Optional, Tuple
from enum import Enum, auto

import numpy as np
import structlog
from numba import jit, float64

from .config import get_settings, PricingParameters

logger = structlog.get_logger(__name__)


# ============================================================================
# Pricing Zones
# ============================================================================

class PricingZone(Enum):
    """定价区域分类"""
    DEEP_OTM = auto()      # 0.01-0.20 or 0.80-0.99
    MODERATE_OTM = auto()  # 0.20-0.40 or 0.60-0.80
    ATM_CORE = auto()      # 0.40-0.60 (Gamma死亡区)


def _classify_pricing_zone(price: float) -> PricingZone:
    """
    根据价格分类定价区域
    
    Args:
        price: 价格 (0-1)
        
    Returns:
        PricingZone枚举
    """
    if price < 0.20 or price > 0.80:
        return PricingZone.DEEP_OTM
    elif 0.40 <= price <= 0.60:
        return PricingZone.ATM_CORE
    else:
        return PricingZone.MODERATE_OTM


# ============================================================================
# Phase 2: Fee Curve Weighted Rebate
# ============================================================================

@jit(float64(float64, float64), nopython=True, cache=True)
def _calculate_dynamic_rebate(price: float, base_rebate_bps: float) -> float:
    """
    计算动态Rebate（Fee Curve Weighted）
    
    官方公式：FeeEquivalent = Shares × Price × 0.25 × (Price × (1 - Price))^2
    
    简化：Rebate_Weight = 0.25 × (p × (1-p))^2
    
    在p=0.50时权重最大（100%）
    在p=0.10或0.90时权重很小（~13%）
    
    Args:
        price: 当前报价价格 (0-1)
        base_rebate_bps: 基础返佣率（在0.50时的值，单位bps）
        
    Returns:
        实际Rebate（decimal）
    """
    # 计算方差
    variance = price * (1.0 - price)
    
    # Fee Curve权重公式
    fee_curve_weight = 0.25 * (variance ** 2.0)
    
    # 归一化到0.50时的权重
    max_weight = 0.25 * (0.25 ** 2.0)  # 0.015625
    normalized_weight = fee_curve_weight / max_weight
    
    # 动态Rebate
    base_rebate = base_rebate_bps / 10000.0
    actual_rebate = base_rebate * normalized_weight
    
    return actual_rebate


# ============================================================================
# Phase 2: Gamma Zone Volatility Adjustment
# ============================================================================

@jit(float64(float64, float64, float64, float64), nopython=True, cache=True)
def _calculate_gamma_adjusted_volatility(
    base_vol: float,
    spot_price: float,
    strike_price: float,
    time_left_seconds: float
) -> float:
    """
    在Gamma区（ATM + 临近到期）动态放大波动率
    
    双因子模型：
    1. ATM因子：价格越接近Strike，Gamma越大
    2. 时间因子：越接近到期，不确定性越极端
    
    Args:
        base_vol: 基础波动率
        spot_price: 当前价格
        strike_price: 行权价
        time_left_seconds: 剩余时间（秒）
        
    Returns:
        调整后的波动率
    """
    # 1. ATM因子
    # ✅ REVERTED: Use BTC prices (spot/strike) - standard option pricing
    # Moneyness = |Spot - Strike| / Strike
    # 越接近0，因子越大
    moneyness = abs(spot_price - strike_price) / strike_price
    atm_factor = 1.0 / max(moneyness, 0.01)  # 防止除零
    atm_factor = min(atm_factor, 10.0)  # 上限10x
    
    # 2. 时间因子（最后5分钟线性放大）
    time_left_min = time_left_seconds / 60.0
    
    if time_left_min > 5.0:
        # 超过5分钟：无额外放大
        time_factor = 1.0
    else:
        # 最后5分钟：线性放大 1x → 5x
        # t=5min: 1.0x
        # t=0min: 5.0x
        time_factor = 1.0 + (5.0 - time_left_min) / 5.0 * 4.0
    
    # 3. 组合因子
    gamma_factor = min(atm_factor * time_factor, 15.0)  # 总上限15x
    
    # 4. 调整波动率
    adjusted_vol = base_vol * gamma_factor
    
    return adjusted_vol


# ============================================================================
# Phase 2: Enhanced Quote Calculation
# ============================================================================

@jit(nopython=True, cache=True)
def _calculate_quotes_v2(
    fair_prob: float,
    base_spread: float,
    inventory: float,
    skew_factor: float,
    spread_multiplier: float,
    min_edge: float,
    time_decay_multiplier: float,
    rebate: float,  # 新增：动态Rebate
    zone_multiplier: float,  # 新增：区域乘数
) -> Tuple[float, float]:
    """
    Phase 2增强版报价计算
    
    新增特性：
    1. Rebate-Aware：考虑返佣后的净边际
    2. Zone-Based：不同区域使用不同策略
    
    Args:
        fair_prob: 公允概率
        base_spread: 基础价差
        inventory: 库存
        skew_factor: 库存偏移因子
        spread_multiplier: 价差乘数（来自Guard）
        min_edge: 最小边际
        time_decay_multiplier: 时间衰减乘数
        rebate: 动态Rebate
        zone_multiplier: 区域乘数
        
    Returns:
        (bid_price, ask_price)
    """
    # 1. 综合乘数
    combined_multiplier = spread_multiplier * time_decay_multiplier * zone_multiplier
    half_spread = base_spread * combined_multiplier
    
    # 2. Rebate调整后的最小边际
    # 原本需要min_edge，但Rebate可以补偿部分
    rebate_adjusted_min_edge = max(
        0.001,  # 绝对最小值（1bp）
        min_edge - rebate
    )
    
    # 3. 确保满足调整后的最小边际
    half_spread = max(half_spread, rebate_adjusted_min_edge)
    
    # 4. 库存偏移
    skew = inventory * skew_factor
    
    # 5. 计算bid/ask
    # ✅ REVERTED: Original logic - aggressive inventory liquidation
    # 多头时（inventory > 0）: 两边都降低（快速甩卖库存）
    # 空头时（inventory < 0）: 两边都提高（快速积累库存）
    bid = fair_prob - half_spread - skew  # 多头时降低bid
    ask = fair_prob + half_spread - skew  # 多头时降低ask（REVERTED - 甩卖策略！）
    
    # 6. 边界检查
    bid = max(0.01, min(bid, 0.99))
    ask = max(0.01, min(ask, 0.99))
    
    # 7. 确保bid < ask
    if bid >= ask:
        mid = (bid + ask) / 2.0
        bid = mid - 0.01
        ask = mid + 0.01
    
    return (bid, ask)


# ============================================================================
# Numba JIT-Compiled Math Functions (复用V1)
# ============================================================================

@jit(float64(float64), nopython=True, cache=True)
def _norm_cdf(x: float) -> float:
    """Standard normal CDF using error function."""
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


@jit(float64(float64, float64, float64, float64, float64), nopython=True, cache=True)
def _binary_call_price(S: float, K: float, T: float, r: float, sigma: float) -> float:
    """
    Binary call option price (Cash-or-Nothing).
    
    用于BTC Binary Options定价。
    """
    if T <= 0:
        return 1.0 if S > K else 0.0
    
    if sigma <= 0:
        return 1.0 if S > K else 0.0
    
    d2 = (math.log(S / K) + (r - 0.5 * sigma * sigma) * T) / (sigma * math.sqrt(T))
    
    return _norm_cdf(d2) * math.exp(-r * T)


# ============================================================================
# Phase 2: Enhanced Pricing Engine
# ============================================================================

@dataclass
class QuoteV2:
    """Phase 2增强版Quote（包含详细指标）"""
    token_id: str
    side: str  # "YES" or "NO"
    bid_price: float
    ask_price: float
    bid_size: float
    ask_size: float
    fair_price: float
    spread: float
    
    # Phase 2新增字段
    rebate: float  # 实际返佣率
    zone: str  # 定价区域
    gamma_factor: float  # Gamma调整因子
    net_edge: float  # 净边际（spread - rebate）
    
    timestamp: float = field(default_factory=time.time)
    
    @property
    def mid_price(self) -> float:
        return (self.bid_price + self.ask_price) / 2.0
    
    @property
    def spread_bps(self) -> int:
        """价差（基点）"""
        return int(self.spread * 10000)
    
    @property
    def net_edge_bps(self) -> int:
        """净边际（基点）"""
        return int(self.net_edge * 10000)


@dataclass
class PricingStateV2:
    """Phase 2增强版状态"""
    yes_fair_price: float = 0.5
    no_fair_price: float = 0.5
    yes_inventory: float = 0.0
    no_inventory: float = 0.0
    time_to_expiry: float = 900.0
    
    # Phase 2新增
    current_zone: PricingZone = PricingZone.ATM_CORE
    gamma_factor: float = 1.0
    volatility_adjusted: float = 0.6
    
    # 统计
    quotes_generated: int = 0
    gamma_triggers: int = 0
    zone_switches: int = 0


class PricingEngineV2:
    """
    Phase 2增强版定价引擎
    
    新特性：
    1. Fee Curve Weighted Rebate
    2. Gamma Zone Volatility Adjustment
    3. Zone-Based Pricing Strategy
    """
    
    def __init__(self, params: Optional[PricingParameters] = None):
        """初始化Phase 2定价引擎"""
        self.params = params or get_settings().pricing_params
        
        # 基础参数
        self._base_half_spread = self.params.base_spread / 2.0
        self._min_edge = 0.005  # 0.5%最小边际
        
        # Phase 2参数
        self._base_rebate_bps = self.params.maker_rebate_bps
        
        # 区域乘数配置
        self._zone_multipliers = {
            PricingZone.DEEP_OTM: 1.5,      # Deep OTM: 保守（低返佣）
            PricingZone.MODERATE_OTM: 1.2,  # Moderate: 平衡
            PricingZone.ATM_CORE: 1.0,      # ATM: 激进（高返佣，但Gamma保护）
        }
        
        # 状态
        self.state = PricingStateV2()
        
        # 基础波动率（将从市场数据获取）
        self._base_volatility = 0.6
        
        # BTC市场参数（15分钟市场）
        self._btc_spot_price = 95000.0
        self._btc_strike_price = 95000.0
        
        logger.info(
            "pricing_engine_v2_initialized",
            base_spread_bps=int(self.params.base_spread * 10000),
            base_rebate_bps=self._base_rebate_bps,
            min_edge_bps=int(self._min_edge * 10000),
        )
    
    def update_btc_params(self, spot: float, strike: float):
        """
        更新BTC市场参数
        
        ✅ REVERTED: Use BTC price-based moneyness - this is the standard approach
        
        Note: While prediction markets use probability (0-1), the Gamma adjustment 
        is based on the underlying BTC volatility, which is price-based.
        
        Args:
            spot: 当前BTC价格
            strike: Strike价格
        """
        self._btc_spot_price = spot
        self._btc_strike_price = strike
        
        # 重新分类区域
        # ✅ Standard option pricing: Use BTC price distance
        moneyness = abs(spot - strike) / strike if strike > 0 else 0.0
        
        if moneyness > 0.05:  # >5%
            self.state.current_zone = PricingZone.DEEP_OTM
        elif moneyness > 0.02:  # 2-5%
            self.state.current_zone = PricingZone.MODERATE_OTM
        else:  # <2%
            self.state.current_zone = PricingZone.ATM_CORE
    
    def update_market_state(
        self,
        yes_price: float,
        no_price: float,
        time_to_expiry: float,
        yes_inventory: float = 0.0,
        no_inventory: float = 0.0,
    ):
        """更新市场状态"""
        self.state.yes_fair_price = yes_price
        self.state.no_fair_price = no_price
        self.state.time_to_expiry = time_to_expiry
        self.state.yes_inventory = yes_inventory
        self.state.no_inventory = no_inventory
        
        # 分类定价区域
        old_zone = self.state.current_zone
        new_zone = _classify_pricing_zone(yes_price)
        
        if new_zone != old_zone:
            self.state.zone_switches += 1
            logger.info(
                "pricing_zone_changed",
                old_zone=old_zone.name,
                new_zone=new_zone.name,
                price=yes_price
            )
        
        self.state.current_zone = new_zone
    
    def generate_quote_v2(
        self,
        token_id: str,
        side: str,
        size: float,
        spread_multiplier: float = 1.0,
    ) -> QuoteV2:
        """
        生成Phase 2增强版Quote
        
        Args:
            token_id: Token ID
            side: "YES" or "NO"
            size: 报价数量
            spread_multiplier: 来自Guard的乘数
            
        Returns:
            QuoteV2对象
        """
        # 1. 获取公允价格
        fair_price = (
            self.state.yes_fair_price if side == "YES" 
            else self.state.no_fair_price
        )
        
        # 2. 获取库存
        inventory = (
            self.state.yes_inventory if side == "YES" 
            else self.state.no_inventory
        )
        
        # 3. Phase 2: 计算动态Rebate
        rebate = _calculate_dynamic_rebate(fair_price, self._base_rebate_bps)
        
        # 4. Phase 2: 计算Gamma调整后的波动率
        gamma_adjusted_vol = _calculate_gamma_adjusted_volatility(
            self._base_volatility,
            self._btc_spot_price,
            self._btc_strike_price,
            self.state.time_to_expiry
        )
        
        # 记录Gamma因子
        gamma_factor = gamma_adjusted_vol / self._base_volatility
        self.state.gamma_factor = gamma_factor
        self.state.volatility_adjusted = gamma_adjusted_vol
        
        if gamma_factor > 2.0:
            self.state.gamma_triggers += 1
            
            # 每10次触发才记录一次日志
            if self.state.gamma_triggers % 10 == 0:
                logger.warning(
                    "gamma_zone_detected",
                    spot=f"${self._btc_spot_price:.2f}",
                    strike=f"${self._btc_strike_price:.2f}",
                    moneyness_pct=f"{abs(self._btc_spot_price - self._btc_strike_price) / self._btc_strike_price * 100:.2f}%",
                    time_left_min=f"{self.state.time_to_expiry / 60:.1f}",
                    gamma_factor=f"{gamma_factor:.1f}x",
                    adjusted_vol=f"{gamma_adjusted_vol:.2f}"
                )
        
        # 5. 计算时间衰减乘数
        tte = self.state.time_to_expiry
        if tte > 300:
            time_decay_mult = 1.0
        elif tte <= 120:
            time_decay_mult = 5.0
        else:
            time_decay_mult = max(1.0, -0.022222222 * tte + 7.666666667)
        
        # 6. 获取区域乘数
        zone_multiplier = self._zone_multipliers[self.state.current_zone]
        
        # 7. Phase 2: 使用增强版报价计算
        bid, ask = _calculate_quotes_v2(
            fair_price,
            self._base_half_spread,
            inventory,
            self.params.inventory_skew_factor,
            spread_multiplier,
            self._min_edge,
            time_decay_mult,
            rebate,  # Phase 2新增
            zone_multiplier,  # Phase 2新增
        )
        
        # 8. 计算净边际
        # ✅ FIX P0-5: Correct net edge calculation
        # spread is bid-ask spread (full, both sides)
        # rebate is maker rebate per side
        # net_edge = (spread / 2) + rebate (per side)
        spread = ask - bid
        half_spread = spread / 2.0
        net_edge = half_spread + rebate  # Net edge per side (was: spread - rebate, BUG!)
        
        # 9. 记录统计
        self.state.quotes_generated += 1
        
        # 10. 详细日志（采样）
        if self.state.quotes_generated % 20 == 0:
            logger.debug(
                "quote_v2_generated",
                side=side,
                zone=self.state.current_zone.name,
                fair=f"{fair_price:.4f}",
                bid=f"{bid:.4f}",
                ask=f"{ask:.4f}",
                spread_bps=int(spread * 10000),
                rebate_bps=int(rebate * 10000),
                net_edge_bps=int(net_edge * 10000),
                gamma=f"{gamma_factor:.1f}x" if gamma_factor > 1.5 else "1.0x",
                time_decay=f"{time_decay_mult:.1f}x" if time_decay_mult > 1.5 else "1.0x",
            )
        
        # 11. 返回Phase 2增强版Quote
        return QuoteV2(
            token_id=token_id,
            side=side,
            bid_price=bid,
            ask_price=ask,
            bid_size=size,
            ask_size=size,
            fair_price=fair_price,
            spread=spread,
            rebate=rebate,
            zone=self.state.current_zone.name,
            gamma_factor=gamma_factor,
            net_edge=net_edge,
        )
    
    def get_pricing_metrics(self) -> dict:
        """
        获取Phase 2定价指标
        
        Returns:
            指标字典
        """
        return {
            'quotes_generated': self.state.quotes_generated,
            'current_zone': self.state.current_zone.name,
            'gamma_factor': self.state.gamma_factor,
            'gamma_triggers': self.state.gamma_triggers,
            'zone_switches': self.state.zone_switches,
            'volatility_base': self._base_volatility,
            'volatility_adjusted': self.state.volatility_adjusted,
            'btc_spot': self._btc_spot_price,
            'btc_strike': self._btc_strike_price,
            'moneyness_pct': abs(self._btc_spot_price - self._btc_strike_price) / self._btc_strike_price * 100,
        }


# Export
__all__ = [
    "PricingEngineV2",
    "QuoteV2",
    "PricingStateV2",
    "PricingZone",
]
