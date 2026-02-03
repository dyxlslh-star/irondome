"""
Iron Dome V7.0 Phase 3.2A - Queue Position Tracker
监控订单队列位置，为智能插队积累数据

功能：
- 实时监控我的订单在队列中的位置
- 估算前面排队的size
- 记录Queue深度数据
- Telegram监控界面

不包含：
- 智能插队逻辑（Phase 3.2B）
- 自动取消/重挂（Phase 3.2B）

设计原则：
- 保守估计（假设在队尾）
- 只监控不干预
- 为Phase 3.2B积累数据
"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Optional, Dict, List, Tuple, Deque
from enum import Enum

import structlog

logger = structlog.get_logger(__name__)


class QueuePositionEstimate(Enum):
    """队列位置分类"""
    FRONT = "FRONT"        # 前3位（优秀）
    GOOD = "GOOD"          # 4-10位（良好）
    MODERATE = "MODERATE"  # 11-30位（中等）
    POOR = "POOR"          # 31-50位（差）
    CRITICAL = "CRITICAL"  # 50+位（极差，基本不会成交）


@dataclass
class QueueSnapshot:
    """队列快照"""
    timestamp: float
    price: float
    side: str  # 'bid' or 'ask'
    total_size: float  # 该价格档位的总size
    my_size: float  # 我的订单size
    ahead_size_estimate: float  # 前面排队的size（保守估计）
    position_estimate: int  # 估算位置（1=第一个）
    position_category: QueuePositionEstimate  # 位置分类
    
    # 统计信息
    time_to_expiry: float  # 距离到期的时间
    pricing_zone: str  # DEEP_OTM / MODERATE_OTM / ATM_CORE
    
    def to_dict(self) -> dict:
        return {
            'timestamp': self.timestamp,
            'price': self.price,
            'side': self.side,
            'total_size': self.total_size,
            'my_size': self.my_size,
            'ahead_size_estimate': self.ahead_size_estimate,
            'position_estimate': self.position_estimate,
            'position_category': self.position_category.value,
            'time_to_expiry': self.time_to_expiry,
            'pricing_zone': self.pricing_zone,
        }


@dataclass
class OrderBookLevel:
    """订单簿价格档位"""
    price: float
    size: float
    timestamp: float


@dataclass
class QueueMetrics:
    """Queue统计指标"""
    total_checks: int = 0
    front_count: int = 0  # FRONT类别的次数
    good_count: int = 0
    moderate_count: int = 0
    poor_count: int = 0
    critical_count: int = 0
    
    avg_ahead_size: float = 0.0
    avg_position: float = 0.0
    
    # 历史快照
    recent_snapshots: Deque[QueueSnapshot] = field(default_factory=lambda: deque(maxlen=100))
    
    def update(self, snapshot: QueueSnapshot):
        """更新统计"""
        self.total_checks += 1
        self.recent_snapshots.append(snapshot)
        
        # 更新分类计数
        if snapshot.position_category == QueuePositionEstimate.FRONT:
            self.front_count += 1
        elif snapshot.position_category == QueuePositionEstimate.GOOD:
            self.good_count += 1
        elif snapshot.position_category == QueuePositionEstimate.MODERATE:
            self.moderate_count += 1
        elif snapshot.position_category == QueuePositionEstimate.POOR:
            self.poor_count += 1
        elif snapshot.position_category == QueuePositionEstimate.CRITICAL:
            self.critical_count += 1
        
        # 更新平均值（增量更新）
        alpha = 0.1  # EMA平滑因子
        self.avg_ahead_size = self.avg_ahead_size * (1 - alpha) + snapshot.ahead_size_estimate * alpha
        self.avg_position = self.avg_position * (1 - alpha) + snapshot.position_estimate * alpha
    
    def get_summary(self) -> dict:
        """获取摘要"""
        if self.total_checks == 0:
            return {
                'total_checks': 0,
                'message': 'No data yet'
            }
        
        return {
            'total_checks': self.total_checks,
            'distribution': {
                'front': f"{self.front_count / self.total_checks * 100:.1f}%",
                'good': f"{self.good_count / self.total_checks * 100:.1f}%",
                'moderate': f"{self.moderate_count / self.total_checks * 100:.1f}%",
                'poor': f"{self.poor_count / self.total_checks * 100:.1f}%",
                'critical': f"{self.critical_count / self.total_checks * 100:.1f}%",
            },
            'averages': {
                'ahead_size': f"{self.avg_ahead_size:.0f}",
                'position': f"{self.avg_position:.0f}",
            }
        }


class QueuePositionTracker:
    """
    Queue Position Tracker - Phase 3.2A (监控版)
    
    功能：
    1. 实时监控我的订单在队列中的位置
    2. 保守估计前面排队的size
    3. 记录Queue深度数据
    4. 为Phase 3.2B的智能插队积累数据
    
    算法：
    - 保守估计：假设我的订单在同价格档位的队尾
    - ahead_size = total_size_at_price - my_size
    
    不包含：
    - 智能插队逻辑（Phase 3.2B）
    - L3真实数据维护（过于复杂）
    """
    
    def __init__(
        self,
        enabled: bool = True,
        check_interval: float = 5.0,  # 每5秒检查一次
    ):
        """
        初始化Queue Tracker
        
        Args:
            enabled: 是否启用
            check_interval: 检查间隔（秒）
        """
        self.enabled = enabled
        self.check_interval = check_interval
        
        # 状态
        self._running = False
        self._task: Optional[asyncio.Task] = None
        self._last_check_time: float = 0.0
        
        # 当前活跃订单的Queue快照
        self._current_snapshots: Dict[str, QueueSnapshot] = {}  # order_id -> snapshot
        
        # 统计指标
        self.metrics = QueueMetrics()
        
        # 最后一次订单簿数据（缓存）
        self._last_book_cache: Optional[Dict] = None
        self._last_book_time: float = 0.0
        self._book_cache_ttl: float = 1.0  # 缓存1秒
        
        logger.info(
            "queue_tracker_initialized",
            enabled=enabled,
            check_interval=check_interval,
        )
    
    async def start(self):
        """启动Queue监控"""
        if not self.enabled:
            logger.info("queue_tracker_disabled")
            return
        
        if self._running:
            logger.warning("queue_tracker_already_running")
            return
        
        self._running = True
        logger.info("queue_tracker_starting")
        
        # 启动监控任务（未来可以添加周期性检查）
        # 目前采用被动检查（由main loop调用）
    
    async def stop(self):
        """停止Queue监控"""
        if not self._running:
            return
        
        self._running = False
        logger.info(
            "queue_tracker_stopped",
            total_checks=self.metrics.total_checks,
        )

    def should_check(self, now: Optional[float] = None) -> bool:
        """
        节流检查频率，避免过于频繁的队列估算。
        
        Returns:
            True if it's time to check again
        """
        if not self.enabled or not self._running:
            return False
        
        now = now or time.time()
        if now - self._last_check_time >= self.check_interval:
            self._last_check_time = now
            return True
        
        return False
    
    def estimate_queue_position(
        self,
        order_id: str,
        my_order: Dict,
        order_book: Dict,
        time_to_expiry: float,
        pricing_zone: str,
    ) -> Optional[QueueSnapshot]:
        """
        估算订单在队列中的位置（保守估计）
        
        Args:
            order_id: 订单ID
            my_order: 我的订单信息 {'price': float, 'size': float, 'side': 'BUY'/'SELL'}
            order_book: 订单簿数据 {'bids': [[price, size]], 'asks': [[price, size]]}
            time_to_expiry: 距离到期的时间（秒）
            pricing_zone: 定价区域
            
        Returns:
            QueueSnapshot或None（如果订单不在订单簿中）
        """
        if not self.enabled:
            return None
        
        try:
            my_price = float(my_order['price'])
            my_size = float(my_order['size'])
            my_side = my_order['side'].lower()  # 'buy' or 'sell'
            
            # 将side转换为bid/ask
            side = 'bid' if my_side == 'buy' else 'ask'
            
            # 获取订单簿对应的一侧
            levels = order_book.get('bids' if side == 'bid' else 'asks', [])
            
            # 查找我的价格档位
            total_size_at_price = None
            for level in levels:
                price, size = float(level[0]), float(level[1])
                if abs(price - my_price) < 1e-6:  # 浮点数比较
                    total_size_at_price = size
                    break
            
            if total_size_at_price is None:
                # 我的订单不在订单簿中（可能刚下单或已成交）
                logger.debug(
                    "order_not_in_book",
                    order_id=order_id,
                    price=my_price,
                    side=side,
                )
                return None
            
            # 保守估计：假设我在队尾
            ahead_size_estimate = max(0, total_size_at_price - my_size)
            
            # 估算位置（假设平均每单100 size）
            avg_order_size = 100.0
            position_estimate = max(1, int(ahead_size_estimate / avg_order_size) + 1)
            
            # 位置分类
            position_category = self._classify_position(position_estimate)
            
            # 创建快照
            snapshot = QueueSnapshot(
                timestamp=time.time(),
                price=my_price,
                side=side,
                total_size=total_size_at_price,
                my_size=my_size,
                ahead_size_estimate=ahead_size_estimate,
                position_estimate=position_estimate,
                position_category=position_category,
                time_to_expiry=time_to_expiry,
                pricing_zone=pricing_zone,
            )
            
            # 保存到当前快照
            self._current_snapshots[order_id] = snapshot
            
            # 更新统计
            self.metrics.update(snapshot)
            
            # 日志记录（采样：每10次记录一次详细日志）
            if self.metrics.total_checks % 10 == 1:
                logger.info(
                    "queue_position_estimated",
                    order_id=order_id[:8],
                    price=my_price,
                    side=side,
                    ahead_size=f"{ahead_size_estimate:.0f}",
                    position=position_estimate,
                    category=position_category.value,
                    zone=pricing_zone,
                    tte=f"{time_to_expiry:.0f}s",
                )
            
            return snapshot
            
        except Exception as e:
            logger.error(
                "queue_position_estimate_failed",
                error=str(e),
                order_id=order_id,
            )
            return None
    
    def _classify_position(self, position: int) -> QueuePositionEstimate:
        """
        分类队列位置
        
        Args:
            position: 估算的队列位置
            
        Returns:
            QueuePositionEstimate枚举
        """
        if position <= 3:
            return QueuePositionEstimate.FRONT
        elif position <= 10:
            return QueuePositionEstimate.GOOD
        elif position <= 30:
            return QueuePositionEstimate.MODERATE
        elif position <= 50:
            return QueuePositionEstimate.POOR
        else:
            return QueuePositionEstimate.CRITICAL
    
    def get_current_snapshot(self, order_id: str) -> Optional[QueueSnapshot]:
        """获取指定订单的当前快照"""
        return self._current_snapshots.get(order_id)
    
    def remove_order(self, order_id: str):
        """移除订单（订单已成交或取消）"""
        if order_id in self._current_snapshots:
            del self._current_snapshots[order_id]
    
    def get_status(self) -> dict:
        """
        获取Queue Tracker状态
        
        Returns:
            状态字典
        """
        summary = self.metrics.get_summary()
        
        # 当前活跃订单的快照
        active_orders = []
        for order_id, snapshot in self._current_snapshots.items():
            active_orders.append({
                'order_id': order_id[:8],
                'price': snapshot.price,
                'side': snapshot.side,
                'ahead_size': f"{snapshot.ahead_size_estimate:.0f}",
                'position': snapshot.position_estimate,
                'category': snapshot.position_category.value,
            })
        
        return {
            'enabled': self.enabled,
            'running': self._running,
            'metrics': summary,
            'active_orders': active_orders,
        }
    
    def get_telegram_status(self) -> str:
        """
        获取Telegram格式的状态报告
        
        Returns:
            格式化的状态字符串
        """
        status = self.get_status()
        
        if not self.enabled:
            return "📊 Queue Tracker: 🔴 禁用"
        
        metrics = status['metrics']
        
        if metrics.get('total_checks', 0) == 0:
            return (
                "📊 Queue Position Tracker 🟢\n"
                "━━━━━━━━━━━━━━━\n"
                "状态: 运行中\n"
                "数据: 等待订单..."
            )
        
        # 构建分布条形图
        dist = metrics['distribution']
        
        text = (
            "📊 Queue Position Tracker 🟢\n"
            "━━━━━━━━━━━━━━━\n"
            f"总检查次数: {metrics['total_checks']}\n"
            "\n"
            "位置分布:\n"
            f"  🟢 前3位: {dist['front']}\n"
            f"  🟡 4-10位: {dist['good']}\n"
            f"  🟠 11-30位: {dist['moderate']}\n"
            f"  🔴 31-50位: {dist['poor']}\n"
            f"  ⚫ 50+位: {dist['critical']}\n"
            "\n"
            "平均值:\n"
            f"  前方Size: {metrics['averages']['ahead_size']}\n"
            f"  估算位置: #{metrics['averages']['position']}\n"
        )
        
        # 当前活跃订单
        active = status['active_orders']
        if active:
            text += "\n当前订单:\n"
            for order in active[:3]:  # 最多显示3个
                emoji = {
                    'FRONT': '🟢',
                    'GOOD': '🟡',
                    'MODERATE': '🟠',
                    'POOR': '🔴',
                    'CRITICAL': '⚫',
                }.get(order['category'], '❓')
                
                text += (
                    f"  {emoji} {order['side'].upper()} @{order['price']:.4f}\n"
                    f"     前方: {order['ahead_size']}, 位置: #{order['position']}\n"
                )
        
        return text


# ============================================================================
# 辅助函数
# ============================================================================

def should_alert_poor_position(snapshot: QueueSnapshot) -> bool:
    """
    判断是否应该警报（位置太差）
    
    Args:
        snapshot: 队列快照
        
    Returns:
        是否应该警报
    """
    # ATM区域：POOR或更差就警报
    if snapshot.pricing_zone == "ATM_CORE":
        return snapshot.position_category in [QueuePositionEstimate.POOR, QueuePositionEstimate.CRITICAL]
    
    # 其他区域：CRITICAL才警报
    return snapshot.position_category == QueuePositionEstimate.CRITICAL


def estimate_fill_probability(
    snapshot: QueueSnapshot,
    market_flow_rate: float = 100.0,  # 假设每秒成交100 size
) -> float:
    """
    估算订单成交概率
    
    Args:
        snapshot: 队列快照
        market_flow_rate: 市场流量（每秒成交的平均size）
        
    Returns:
        成交概率（0.0-1.0）
    """
    # 估算等待时间
    wait_time = snapshot.ahead_size_estimate / market_flow_rate
    
    # ✅ 除零保护：检查 time_to_expiry 是否为零
    if snapshot.time_to_expiry <= 0:
        # Market已到期或即将到期，成交概率极低
        return 0.01  # 1%概率（接近零但不完全为零）
    
    # 如果等待时间超过剩余时间，概率接近0
    if wait_time > snapshot.time_to_expiry:
        return 0.05  # 5%概率（保留一点希望）
    
    # 否则，概率 = 1 - (wait_time / time_to_expiry)
    # 此时 time_to_expiry > 0，除法安全
    fill_prob = 1.0 - (wait_time / snapshot.time_to_expiry)
    
    return max(0.0, min(1.0, fill_prob))
