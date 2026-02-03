"""
Iron Dome V6.7 - Signal Fusion Engine
GodsEye 2.0 Architecture

多数据源信号融合引擎
实现Binance(速度) + Coinbase(准确度)的EMA基差平滑算法
"""

from __future__ import annotations

import time
from collections import deque
from dataclasses import dataclass, field
from typing import Deque, Dict, Optional

import numpy as np
import structlog

logger = structlog.get_logger(__name__)


@dataclass
class SourceState:
    """单个数据源的状态"""
    role: str  # 'SCOUT', 'ANCHOR', 'BACKUP'
    weight: float  # UMA权重
    price: float = 0.0
    timestamp: float = 0.0
    
    def update(self, price: float, timestamp: float):
        """Update price and timestamp."""
        self.price = price
        self.timestamp = timestamp
    
    def is_fresh(self, max_age: float = 5.0) -> bool:
        """Check if data is fresh."""
        if self.timestamp <= 0:
            return False
        return (time.time() - self.timestamp) < max_age


@dataclass
class BasisSnapshot:
    """基差快照（用于历史分析）"""
    timestamp: float
    p_binance: float
    p_coinbase: float
    p_bitstamp: float
    basis_raw: float  # Coinbase - Binance
    basis_ema: float
    fused_price: float


class SignalFusionEngine:
    """
    Signal Fusion Engine - GodsEye 2.0核心算法
    
    融合多数据源价格信号，对齐UMA结算标准
    
    算法：
    1. Binance: 速度先锋（快速反应）
    2. Coinbase: 准确锚点（UMA圣经，40%权重）
    3. 融合公式：S_final = P_Binance + EMA(P_Coinbase - P_Binance)
    4. 自适应Alpha：突变时快速跟进，平稳时平滑噪声
    """
    
    def __init__(self, config: Optional[Dict] = None):
        """
        Initialize fusion engine.
        
        Args:
            config: Optional configuration dict
        """
        # Data sources with roles (weights are for reference/monitoring only)
        # Note: Fusion algorithm uses basis-tracking method (fused = p_binance + basis_ema)
        # This provides better UMA alignment than simple weighted average.
        # Weights represent theoretical importance for monitoring dashboards.
        self.sources = {
            'binance': SourceState(role='SCOUT', weight=0.30),   # Speed leader
            'coinbase': SourceState(role='ANCHOR', weight=0.40), # UMA reference
            'bitstamp': SourceState(role='BACKUP', weight=0.15), # Backup source
        }
        
        # Basis tracking
        self.basis_ema = 0.0
        self.basis_alpha_normal = 0.1  # 正常平滑
        self.basis_alpha_jump = 0.5    # 突变快速响应
        self.jump_threshold = 30.0     # $30突变阈值
        
        # Alarm thresholds
        # ✅ FIX: Adjusted for short-term markets (15-minute) with higher volatility
        # ✅ FIX: Increased WARNING from $80 to $120 to reduce false alarms
        self.basis_alarm_warning = 120.0  # $120 WARNING (was $80)
        self.basis_alarm_halt = 150.0     # $150 HALT (was $50) - matches .env setting
        
        # History (for monitoring and analysis)
        self.basis_history: Deque[BasisSnapshot] = deque(maxlen=1000)
        
        # Statistics
        self.stats = {
            'total_updates': 0,
            'jump_detections': 0,
            'warning_alerts': 0,
            'halt_alerts': 0,
        }
        
        # ✅ FIX: Alert cooldown to prevent log flooding
        self._last_halt_alert_time = 0.0
        self._last_warning_alert_time = 0.0
        self._alert_cooldown = 60.0  # Only log same alert once per 60 seconds
        
        logger.info(
            "signal_fusion_engine_initialized",
            alpha_normal=self.basis_alpha_normal,
            alpha_jump=self.basis_alpha_jump,
            jump_threshold=self.jump_threshold,
            alarm_warning=self.basis_alarm_warning,
            alarm_halt=self.basis_alarm_halt,
        )
    
    def on_price_update(
        self,
        source_name: str,
        price: float,
        timestamp: float
    ) -> Optional[float]:
        """
        接收单个数据源的价格更新并计算融合价格
        
        Args:
            source_name: 'binance', 'coinbase', 或 'bitstamp'
            price: 价格
            timestamp: 时间戳
            
        Returns:
            融合后的价格，如果数据不足返回None
        """
        if source_name not in self.sources:
            logger.error("unknown_source", source=source_name)
            return None
        
        # Update source state
        self.sources[source_name].update(price, timestamp)
        self.stats['total_updates'] += 1
        
        # Compute fused price
        return self.compute_fused_price()
    
    def compute_fused_price(self) -> Optional[float]:
        """
        计算融合价格
        
        优先级策略：
        1. Binance + Coinbase双活 → 融合算法
        2. 只有Coinbase → 直接使用（锚点优先）
        3. 只有Binance → 直接使用（先锋独立）
        4. Bitstamp备份 → 最后选择
        5. 无数据 → None
        
        Returns:
            融合价格或None
        """
        binance = self.sources['binance']
        coinbase = self.sources['coinbase']
        bitstamp = self.sources['bitstamp']
        
        # 策略1：Binance + Coinbase双活（最优）
        if binance.is_fresh() and coinbase.is_fresh():
            return self._fuse_binance_coinbase(
                binance.price,
                coinbase.price,
                bitstamp.price if bitstamp.is_fresh() else 0.0
            )
        
        # 策略2：只有Coinbase（锚点优先）
        elif coinbase.is_fresh():
            logger.warning(
                "fallback_to_coinbase_only",
                binance_age=binance.timestamp,
                coinbase_price=coinbase.price
            )
            return coinbase.price
        
        # 策略3：只有Binance（先锋独立）
        elif binance.is_fresh():
            logger.warning(
                "fallback_to_binance_only",
                coinbase_age=coinbase.timestamp,
                binance_price=binance.price
            )
            return binance.price
        
        # 策略4：Bitstamp备份
        elif bitstamp.is_fresh():
            logger.error(
                "fallback_to_bitstamp_backup",
                bitstamp_price=bitstamp.price
            )
            return bitstamp.price
        
        # 策略5：所有数据源都过期
        else:
            logger.error(
                "all_sources_stale",
                binance_age=time.time() - binance.timestamp if binance.timestamp > 0 else -1,
                coinbase_age=time.time() - coinbase.timestamp if coinbase.timestamp > 0 else -1,
                bitstamp_age=time.time() - bitstamp.timestamp if bitstamp.timestamp > 0 else -1,
                action="HALT_RECOMMENDED"
            )
            return None
    
    def _fuse_binance_coinbase(
        self,
        p_binance: float,
        p_coinbase: float,
        p_bitstamp: float
    ) -> float:
        """
        Binance-Coinbase融合算法（核心逻辑）
        
        公式：S_final = P_Binance + EMA(P_Coinbase - P_Binance)
        
        自适应Alpha：
        - 正常：alpha=0.1 (平滑噪声)
        - 突变：alpha=0.5 (快速跟进)
        
        Args:
            p_binance: Binance价格
            p_coinbase: Coinbase价格
            p_bitstamp: Bitstamp价格（可选，用于记录）
            
        Returns:
            融合价格
        """
        # 1. 计算实时基差
        current_basis = p_coinbase - p_binance
        
        # 2. 检测基差突变（自适应alpha）
        if abs(current_basis - self.basis_ema) > self.jump_threshold:
            alpha = self.basis_alpha_jump
            self.stats['jump_detections'] += 1
            logger.warning(
                "basis_jump_detected",
                current_basis=f"{current_basis:+.2f}",
                ema_basis=f"{self.basis_ema:+.2f}",
                delta=f"{abs(current_basis - self.basis_ema):.2f}",
                alpha=alpha,
                action="fast_convergence"
            )
        else:
            alpha = self.basis_alpha_normal
        
        # 3. 更新EMA基差
        if self.basis_ema == 0.0:
            # 首次初始化
            self.basis_ema = current_basis
        else:
            self.basis_ema = (current_basis * alpha) + (self.basis_ema * (1 - alpha))
        
        # 4. 基差警报检查（带冷却机制避免日志轰炸）
        abs_basis = abs(self.basis_ema)
        now = time.time()
        
        if abs_basis > self.basis_alarm_halt:
            self.stats['halt_alerts'] += 1
            # ✅ FIX: Only log if cooldown period has passed
            if now - self._last_halt_alert_time > self._alert_cooldown:
                logger.error(
                    "basis_alarm_HALT",
                    basis=f"{self.basis_ema:+.2f}",
                    threshold=self.basis_alarm_halt,
                    action="STOP_QUOTING_IMMEDIATELY",
                    reason=f"基差超过${self.basis_alarm_halt:.0f}，UMA争议风险极高",
                    suppressed_alerts=self.stats['halt_alerts']
                )
                self._last_halt_alert_time = now
        elif abs_basis > self.basis_alarm_warning:
            self.stats['warning_alerts'] += 1
            # ✅ FIX: Only log if cooldown period has passed
            if now - self._last_warning_alert_time > self._alert_cooldown:
                logger.warning(
                    "basis_alarm_WARNING",
                    basis=f"{self.basis_ema:+.2f}",
                    threshold=self.basis_alarm_warning,
                    action="WIDEN_SPREADS",
                    reason=f"基差超过${self.basis_alarm_warning:.0f}，进入防御模式",
                    suppressed_alerts=self.stats['warning_alerts']
                )
                self._last_warning_alert_time = now
        
        # 5. 融合价格
        # ⚠️ FIX P0-18: Current method does NOT use weights
        # Uses basis-tracking method instead: fused = p_binance + EMA(basis)
        # Alternative weighted method: fused = 0.30*binance + 0.40*coinbase + 0.15*bitstamp
        fused_price = p_binance + self.basis_ema  # Basis-tracking method
        
        # 6. 记录历史（用于分析）
        snapshot = BasisSnapshot(
            timestamp=time.time(),
            p_binance=p_binance,
            p_coinbase=p_coinbase,
            p_bitstamp=p_bitstamp,
            basis_raw=current_basis,
            basis_ema=self.basis_ema,
            fused_price=fused_price,
        )
        self.basis_history.append(snapshot)
        
        # 7. 详细日志（调试用）
        logger.debug(
            "price_fusion",
            binance=f"{p_binance:.2f}",
            coinbase=f"{p_coinbase:.2f}",
            basis_raw=f"{current_basis:+.2f}",
            basis_ema=f"{self.basis_ema:+.2f}",
            fused=f"{fused_price:.2f}",
            alpha=f"{alpha:.2f}"
        )
        
        return fused_price
    
    def get_basis_stats(self) -> Dict[str, float]:
        """
        获取基差统计信息（用于监控Dashboard）
        
        Returns:
            统计指标字典
        """
        if not self.basis_history:
            return {}
        
        # 最近100个tick的统计
        recent = list(self.basis_history)[-100:]
        
        basis_values = [s.basis_raw for s in recent]
        
        return {
            'basis_current': self.basis_ema,
            'basis_mean': np.mean(basis_values),
            'basis_std': np.std(basis_values),
            'basis_min': np.min(basis_values),
            'basis_max': np.max(basis_values),
            'basis_median': np.median(basis_values),
            'samples': len(recent),
            
            # 警报统计
            'total_updates': self.stats['total_updates'],
            'jump_detections': self.stats['jump_detections'],
            'warning_alerts': self.stats['warning_alerts'],
            'halt_alerts': self.stats['halt_alerts'],
        }
    
    def get_current_basis(self) -> float:
        """获取当前EMA基差"""
        return self.basis_ema
    
    def get_source_states(self) -> Dict[str, Dict]:
        """
        获取所有数据源状态
        
        Returns:
            数据源状态字典
        """
        now = time.time()
        return {
            name: {
                'role': source.role,
                'weight': source.weight,
                'price': source.price,
                'age_seconds': now - source.timestamp if source.timestamp > 0 else -1,
                'is_fresh': source.is_fresh(),
            }
            for name, source in self.sources.items()
        }
    
    def should_halt(self) -> bool:
        """
        检查是否应该停止报价（基差警报）
        
        Returns:
            True如果基差超过HALT阈值
        """
        return abs(self.basis_ema) > self.basis_alarm_halt
    
    def should_widen_spreads(self) -> bool:
        """
        检查是否应该扩大价差（基差警告）
        
        Returns:
            True如果基差超过WARNING阈值
        """
        return abs(self.basis_ema) > self.basis_alarm_warning
