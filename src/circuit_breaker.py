"""
Iron Dome V6.8 - Global Circuit Breaker
全局熔断器：最后一道防线

作用：
1. 监控全局风险指标
2. 触发条件时停止交易
3. 强制冷却期
4. Telegram紧急通知

优先级：高于所有其他模块
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from collections import deque
from typing import Dict, Optional, Deque, Any
from enum import Enum, auto
from datetime import datetime

import structlog

logger = structlog.get_logger(__name__)


# ============================================================================
# Enums and Data Classes
# ============================================================================

class BreakerState(Enum):
    """熔断器状态"""
    NORMAL = auto()      # 正常运行
    WARNING = auto()     # 警告状态（接近阈值）
    TRIPPED = auto()     # 熔断触发（停止交易）
    COOLDOWN = auto()    # 冷却期（等待恢复）


class BreakerType(Enum):
    """熔断器类型"""
    DAILY_LOSS = auto()          # 每日最大亏损
    MAX_POSITION = auto()        # 最大持仓
    LOSING_STREAK = auto()       # 连败
    TRADE_VELOCITY = auto()      # 成交速度异常
    API_HEALTH = auto()          # API健康度
    DRAWDOWN_GLOBAL = auto()     # 全局回撤


@dataclass
class BreakerConfig:
    """熔断器配置"""
    # 每日最大亏损（USDC）
    max_daily_loss: float = 100.0
    
    # 最大持仓（USDC）
    max_position_size: float = 2000.0
    
    # 连败熔断
    losing_streak_threshold: int = 10
    losing_streak_cooldown: int = 1800  # 30分钟
    
    # 成交速度异常
    max_trades_per_minute: int = 100
    
    # API健康度
    api_error_rate_threshold: float = 0.10  # 10%
    
    # 全局回撤
    max_global_drawdown_percent: float = 20.0  # 20%
    
    # 冷却时间（秒）
    cooldown_duration: int = 3600  # 1小时
    
    # 警告阈值（触发阈值的百分比）
    warning_threshold_pct: float = 0.80  # 80%
    
    # ✅ FIX H1: Add starting_capital parameter (was hardcoded as 1000.0)
    starting_capital: float = 10000.0  # 默认起始资金


@dataclass
class TradingDay:
    """交易日统计"""
    date: str  # YYYY-MM-DD
    starting_capital: float
    trades: int = 0
    pnl: float = 0.0
    max_position: float = 0.0
    losing_streak: int = 0
    winning_streak: int = 0
    last_trade_time: float = 0.0


# ============================================================================
# Global Circuit Breaker
# ============================================================================

class GlobalCircuitBreaker:
    """
    全局熔断器 - 最后一道防线
    
    作用：
    1. 监控全局风险指标
    2. 触发条件时停止交易
    3. 强制冷却期
    4. Telegram紧急通知
    
    优先级：高于所有其他模块
    """
    
    def __init__(self, config: Optional[BreakerConfig] = None):
        """
        Initialize global circuit breaker.
        
        Args:
            config: Breaker configuration
        """
        self.config = config or BreakerConfig()
        
        # 当前状态
        self.state = BreakerState.NORMAL
        self.tripped_by: Optional[BreakerType] = None
        self.trip_time: Optional[float] = None
        self.trip_reason: str = ""
        
        # 交易日统计
        self.current_day = self._initialize_trading_day()
        
        # ✅ REVERTED: Add global peak tracking for true drawdown calculation
        self.all_time_peak_capital: float = 1000.0  # Will be updated from actual balance
        self.all_time_total_capital: float = 1000.0  # Current total equity
        
        # 历史追踪
        self.trade_history: Deque[Dict] = deque(maxlen=1000)
        self.recent_trades: Deque[float] = deque(maxlen=100)  # 时间戳
        
        # API健康度
        self.api_calls: Deque[bool] = deque(maxlen=100)  # True=成功, False=失败
        
        # 熔断计数器
        self.breaker_stats = {
            BreakerType.DAILY_LOSS: 0,
            BreakerType.MAX_POSITION: 0,
            BreakerType.LOSING_STREAK: 0,
            BreakerType.TRADE_VELOCITY: 0,
            BreakerType.API_HEALTH: 0,
            BreakerType.DRAWDOWN_GLOBAL: 0,
        }
        
        logger.info(
            "circuit_breaker_initialized",
            max_daily_loss=self.config.max_daily_loss,
            max_position_size=self.config.max_position_size,
            losing_streak_threshold=self.config.losing_streak_threshold
        )
    
    def _initialize_trading_day(self) -> TradingDay:
        """
        初始化交易日
        
        ✅ FIX H1: Now uses config.starting_capital instead of hardcoded value
        """
        return TradingDay(
            date=datetime.now().strftime("%Y-%m-%d"),
            starting_capital=self.config.starting_capital,  # ✅ FIX H1: Use config value
        )
    
    def _check_new_day(self):
        """检查是否是新的一天，如果是则重置统计"""
        current_date = datetime.now().strftime("%Y-%m-%d")
        if current_date != self.current_day.date:
            logger.info(
                "trading_day_summary",
                date=self.current_day.date,
                trades=self.current_day.trades,
                pnl=self.current_day.pnl,
                losing_streak_max=self.current_day.losing_streak,
                winning_streak_max=self.current_day.winning_streak
            )
            self.current_day = self._initialize_trading_day()
    
    def should_halt(self) -> bool:
        """
        检查是否应该停止交易（主入口）
        
        Returns:
            True = 熔断触发，应该停止交易
            False = 正常，可以继续
        """
        # 检查新的一天
        self._check_new_day()
        
        # 如果已经熔断，检查是否可以恢复
        if self.state == BreakerState.TRIPPED:
            if self._check_cooldown_complete():
                self._reset_breaker()
                return False
            else:
                # 仍在冷却期
                return True
        
        # 正常状态，不阻止交易
        return False
    
    def check_before_trade(
        self,
        current_pnl: float,
        current_position: float,
        current_total_equity: Optional[float] = None
    ) -> bool:
        """
        交易前检查：是否允许交易
        
        Args:
            current_pnl: 当前盈亏
            current_position: 当前持仓（绝对值）
            current_total_equity: 当前总资产（用于全局回撤计算）
            
        Returns:
            True = 允许交易
            False = 熔断触发，拒绝交易
        """
        # ✅ Update all-time total capital for drawdown calculation
        if current_total_equity is not None:
            self.all_time_total_capital = current_total_equity
        
        # 检查新的一天
        self._check_new_day()
        
        # 如果已经熔断，检查是否可以恢复
        if self.state == BreakerState.TRIPPED:
            if self._check_cooldown_complete():
                self._reset_breaker()
            else:
                logger.warning(
                    "trade_rejected_breaker_tripped",
                    tripped_by=self.tripped_by.name if self.tripped_by else "UNKNOWN",
                    cooldown_remaining=self._get_cooldown_remaining()
                )
                return False
        
        # 检查所有熔断条件
        breaker_checks = [
            self._check_daily_loss(current_pnl),
            self._check_max_position(current_position),
            self._check_losing_streak(),
            self._check_trade_velocity(),
            self._check_api_health(),
            self._check_global_drawdown(current_pnl),
        ]
        
        # 如果任何一个检查触发熔断
        for breaker_type, should_trip, reason in breaker_checks:
            if should_trip:
                self._trip_breaker(breaker_type, reason)
                return False
        
        return True
    
    def _check_daily_loss(self, current_pnl: float) -> tuple[BreakerType, bool, str]:
        """
        检查每日最大亏损
        
        ✅ FIX P0-9: Use daily PnL instead of cumulative PnL
        ✅ Type-safe: Ensures consistent float comparison
        """
        # ✅ FIX: Use self.current_day.pnl (daily PnL) instead of current_pnl (cumulative)
        daily_pnl = float(self.current_day.pnl)
        threshold = -float(self.config.max_daily_loss)
        
        if daily_pnl < threshold:
            reason = f"每日亏损${abs(daily_pnl):.2f}超过限制${self.config.max_daily_loss:.2f}"
            logger.error(
                "breaker_daily_loss_exceeded",
                daily_pnl=daily_pnl,
                threshold=threshold,
                action="TRIP"
            )
            return (BreakerType.DAILY_LOSS, True, reason)
        
        # 警告阈值
        warning_threshold = float(threshold * self.config.warning_threshold_pct)
        if daily_pnl < warning_threshold:
            if self.state != BreakerState.WARNING:
                self.state = BreakerState.WARNING
                logger.warning(
                    "breaker_daily_loss_warning",
                    daily_pnl=daily_pnl,
                    threshold=warning_threshold,
                    remaining=abs(warning_threshold - daily_pnl)
                )
        
        return (BreakerType.DAILY_LOSS, False, "")
    
    def _check_max_position(self, current_position: float) -> tuple[BreakerType, bool, str]:
        """检查最大持仓"""
        abs_position = abs(current_position)
        
        if abs_position > self.config.max_position_size:
            reason = f"持仓${abs_position:.2f}超过限制${self.config.max_position_size:.2f}"
            logger.error(
                "breaker_max_position_exceeded",
                position=abs_position,
                threshold=self.config.max_position_size,
                action="TRIP"
            )
            return (BreakerType.MAX_POSITION, True, reason)
        
        return (BreakerType.MAX_POSITION, False, "")
    
    def _check_losing_streak(self) -> tuple[BreakerType, bool, str]:
        """检查连败熔断"""
        if self.current_day.losing_streak >= self.config.losing_streak_threshold:
            reason = f"连续{self.current_day.losing_streak}笔亏损"
            logger.error(
                "breaker_losing_streak",
                streak=self.current_day.losing_streak,
                threshold=self.config.losing_streak_threshold,
                action="TRIP_COOLDOWN"
            )
            return (BreakerType.LOSING_STREAK, True, reason)
        
        # 警告阈值
        warning_threshold = int(self.config.losing_streak_threshold * self.config.warning_threshold_pct)
        if self.current_day.losing_streak >= warning_threshold:
            if self.state != BreakerState.WARNING:
                self.state = BreakerState.WARNING
                logger.warning(
                    "breaker_losing_streak_warning",
                    streak=self.current_day.losing_streak,
                    threshold=self.config.losing_streak_threshold
                )
        
        return (BreakerType.LOSING_STREAK, False, "")
    
    def _check_trade_velocity(self) -> tuple[BreakerType, bool, str]:
        """检查成交速度异常"""
        now = time.time()
        
        # 统计最近1分钟的成交数
        recent_count = sum(
            1 for t in self.recent_trades
            if now - t < 60.0
        )
        
        if recent_count > self.config.max_trades_per_minute:
            reason = f"1分钟内成交{recent_count}笔，超过限制{self.config.max_trades_per_minute}笔"
            logger.error(
                "breaker_trade_velocity_anomaly",
                trades_per_minute=recent_count,
                threshold=self.config.max_trades_per_minute,
                action="TRIP"
            )
            return (BreakerType.TRADE_VELOCITY, True, reason)
        
        return (BreakerType.TRADE_VELOCITY, False, "")
    
    def _check_api_health(self) -> tuple[BreakerType, bool, str]:
        """检查API健康度"""
        if len(self.api_calls) < 20:
            # 样本不足，不触发
            return (BreakerType.API_HEALTH, False, "")
        
        success_count = sum(1 for call in self.api_calls if call)
        error_rate = 1.0 - (success_count / len(self.api_calls))
        
        if error_rate > self.config.api_error_rate_threshold:
            reason = f"API错误率{error_rate*100:.1f}%超过限制{self.config.api_error_rate_threshold*100:.1f}%"
            logger.error(
                "breaker_api_health_degraded",
                error_rate=f"{error_rate*100:.1f}%",
                threshold=f"{self.config.api_error_rate_threshold*100:.1f}%",
                success_count=success_count,
                total_calls=len(self.api_calls),
                action="TRIP"
            )
            return (BreakerType.API_HEALTH, True, reason)
        
        return (BreakerType.API_HEALTH, False, "")
    
    def _check_global_drawdown(self, current_pnl: float) -> tuple[BreakerType, bool, str]:
        """
        检查全局回撤
        
        ✅ REVERTED: Check GLOBAL drawdown (all-time peak vs current), not daily
        ✅ Type-safe: Ensures consistent float calculation
        """
        # ✅ REVERTED: Use all-time peak capital for true drawdown calculation
        # current_pnl is cumulative PnL passed from check()
        current_total_capital = float(self.all_time_total_capital)
        
        # Update all-time peak if we've reached a new high
        if current_total_capital > self.all_time_peak_capital:
            self.all_time_peak_capital = current_total_capital
        
        # Calculate drawdown from all-time peak
        if self.all_time_peak_capital <= 0:
            return (BreakerType.DRAWDOWN_GLOBAL, False, "")
        
        drawdown_pct = ((self.all_time_peak_capital - current_total_capital) / self.all_time_peak_capital) * 100.0
        max_drawdown = float(self.config.max_global_drawdown_percent)
        
        if drawdown_pct > max_drawdown:
            reason = f"全局回撤{drawdown_pct:.2f}%超过限制{self.config.max_global_drawdown_percent:.2f}%"
            logger.error(
                "breaker_global_drawdown",
                drawdown_pct=f"{drawdown_pct:.2f}%",
                threshold=f"{self.config.max_global_drawdown_percent:.2f}%",
                all_time_peak=self.all_time_peak_capital,
                current_capital=current_total_capital,
                action="TRIP"
            )
            return (BreakerType.DRAWDOWN_GLOBAL, True, reason)
        
        return (BreakerType.DRAWDOWN_GLOBAL, False, "")
    
    def _trip_breaker(self, breaker_type: BreakerType, reason: str):
        """触发熔断"""
        self.state = BreakerState.TRIPPED
        self.tripped_by = breaker_type
        self.trip_time = time.time()
        self.trip_reason = reason
        
        # 更新统计
        self.breaker_stats[breaker_type] += 1
        
        logger.critical(
            "CIRCUIT_BREAKER_TRIPPED",
            breaker_type=breaker_type.name,
            reason=reason,
            state="TRADING_HALTED",
            cooldown_duration=self.config.cooldown_duration,
            cooldown_until=datetime.fromtimestamp(
                time.time() + self.config.cooldown_duration
            ).isoformat(),
            action="STOP_ALL_TRADING"
        )
    
    def _reset_breaker(self):
        """重置熔断器"""
        logger.info(
            "circuit_breaker_reset",
            previous_state=self.state.name,
            tripped_by=self.tripped_by.name if self.tripped_by else None,
            cooldown_elapsed=self._get_cooldown_elapsed(),
            action="RESUME_TRADING"
        )
        
        self.state = BreakerState.NORMAL
        self.tripped_by = None
        self.trip_time = None
        self.trip_reason = ""
    
    def _check_cooldown_complete(self) -> bool:
        """检查冷却期是否完成"""
        if self.trip_time is None:
            return True
        
        elapsed = time.time() - self.trip_time
        return elapsed >= self.config.cooldown_duration
    
    def _get_cooldown_remaining(self) -> float:
        """获取剩余冷却时间（秒）"""
        if self.trip_time is None:
            return 0.0
        
        elapsed = time.time() - self.trip_time
        remaining = max(0, self.config.cooldown_duration - elapsed)
        return remaining
    
    def _get_cooldown_elapsed(self) -> float:
        """获取已经冷却的时间（秒）"""
        if self.trip_time is None:
            return 0.0
        
        return time.time() - self.trip_time
    
    def on_trade_completed(self, trade_pnl: float, timestamp: Optional[float] = None):
        """
        交易完成后更新统计
        
        Args:
            trade_pnl: 交易盈亏
            timestamp: 交易时间戳（可选）
        """
        if timestamp is None:
            timestamp = time.time()
        
        # 更新交易日统计
        self.current_day.trades += 1
        self.current_day.pnl += trade_pnl
        self.current_day.last_trade_time = timestamp
        
        # 更新连败/连胜
        if trade_pnl < 0:
            self.current_day.losing_streak += 1
            self.current_day.winning_streak = 0
        else:
            self.current_day.winning_streak += 1
            self.current_day.losing_streak = 0
        
        # 记录到历史
        self.trade_history.append({
            'timestamp': timestamp,
            'pnl': trade_pnl,
            'cumulative_pnl': self.current_day.pnl
        })
        
        # 记录到速度队列
        self.recent_trades.append(timestamp)
        
        logger.info(
            "breaker_trade_recorded",
            pnl=f"{trade_pnl:+.2f}",
            daily_pnl=f"{self.current_day.pnl:+.2f}",
            losing_streak=self.current_day.losing_streak,
            winning_streak=self.current_day.winning_streak,
            trades_today=self.current_day.trades
        )
    
    def on_api_call(self, success: bool):
        """
        记录API调用结果
        
        Args:
            success: API调用是否成功
        """
        self.api_calls.append(success)
    
    def update_position(self, position: float):
        """
        更新最大持仓记录
        
        Args:
            position: 当前持仓
        """
        abs_position = abs(position)
        if abs_position > self.current_day.max_position:
            self.current_day.max_position = abs_position
    
    def manual_reset(self) -> bool:
        """
        手动重置熔断器（管理员操作）
        
        Returns:
            True = 重置成功
            False = 无需重置（未熔断）
        """
        if self.state == BreakerState.TRIPPED:
            logger.warning(
                "circuit_breaker_manual_reset",
                tripped_by=self.tripped_by.name if self.tripped_by else None,
                trip_reason=self.trip_reason,
                cooldown_remaining=self._get_cooldown_remaining(),
                action="MANUAL_OVERRIDE"
            )
            self._reset_breaker()
            return True
        return False
    
    def get_status(self) -> Dict[str, Any]:
        """获取熔断器状态（用于Telegram显示）"""
        api_success_rate = 0.0
        if len(self.api_calls) > 0:
            api_success_rate = sum(1 for c in self.api_calls if c) / len(self.api_calls)
        
        status = {
            'state': self.state.name,
            'tripped_by': self.tripped_by.name if self.tripped_by else None,
            'trip_reason': self.trip_reason if self.trip_reason else None,
            'cooldown_remaining': self._get_cooldown_remaining(),
            'cooldown_remaining_min': self._get_cooldown_remaining() / 60,
            'daily_stats': {
                'date': self.current_day.date,
                'pnl': self.current_day.pnl,
                'trades': self.current_day.trades,
                'losing_streak': self.current_day.losing_streak,
                'winning_streak': self.current_day.winning_streak,
                'max_position': self.current_day.max_position,
            },
            'api_health': {
                'success_rate': api_success_rate,
                'recent_calls': len(self.api_calls),
            },
            'trip_counts': {k.name: v for k, v in self.breaker_stats.items()},
            'thresholds': {
                'max_daily_loss': self.config.max_daily_loss,
                'max_position_size': self.config.max_position_size,
                'losing_streak_threshold': self.config.losing_streak_threshold,
                'max_trades_per_minute': self.config.max_trades_per_minute,
                'api_error_rate_threshold': self.config.api_error_rate_threshold,
                'max_global_drawdown_percent': self.config.max_global_drawdown_percent,
            }
        }
        
        return status
    
    def get_warning_status(self) -> Optional[str]:
        """
        获取警告状态（如果接近阈值）
        
        Returns:
            警告信息，如果没有警告则返回None
        """
        if self.state == BreakerState.WARNING:
            warnings = []
            
            # 检查每日亏损
            pnl_threshold = -self.config.max_daily_loss * self.config.warning_threshold_pct
            if self.current_day.pnl < pnl_threshold:
                warnings.append(
                    f"每日亏损接近限制 (${abs(self.current_day.pnl):.2f}/${self.config.max_daily_loss:.2f})"
                )
            
            # 检查连败
            streak_threshold = int(self.config.losing_streak_threshold * self.config.warning_threshold_pct)
            if self.current_day.losing_streak >= streak_threshold:
                warnings.append(
                    f"连败接近限制 ({self.current_day.losing_streak}/{self.config.losing_streak_threshold})"
                )
            
            if warnings:
                return "; ".join(warnings)
        
        return None
