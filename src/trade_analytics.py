"""
Iron Dome V6.6.2++ - Trade Analytics Module
交易质量分析器：延迟-盈亏关联分析

高性能设计：
- 主线程零阻塞（< 0.001ms）
- 后台异步分析
- 无锁队列
- 批量处理
"""
from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Any
from collections import defaultdict, deque

import structlog

logger = structlog.get_logger(__name__)


# ============================================================================
# Data Structures
# ============================================================================

@dataclass
class TradeRecord:
    """单笔交易记录"""
    timestamp: float
    order_id: str
    side: str  # "BUY" or "SELL"
    token_id: str
    
    # 价格信息
    executed_price: float
    expected_price: float
    size: float
    
    # 延迟信息
    deribit_latency: float  # Deribit 数据延迟
    api_latency: float  # Polymarket API 延迟
    
    # 交易质量
    slippage: float = 0.0  # 滑点
    adverse_selection: bool = False  # 是否被逆向选择
    pnl: float = 0.0  # 该笔交易的盈亏（如果有）
    
    # 市场条件
    market_volatility: float = 0.0
    spread: float = 0.0
    operation_mode: str = "NORMAL"  # Guard 模式


@dataclass
class LatencyBucket:
    """延迟区间统计"""
    min_latency: float
    max_latency: float
    
    # 计数
    trade_count: int = 0
    
    # 盈亏
    total_pnl: float = 0.0
    positive_pnl_count: int = 0
    negative_pnl_count: int = 0
    
    # 交易质量
    total_slippage: float = 0.0
    adverse_selection_count: int = 0
    
    # API 性能
    total_api_latency: float = 0.0
    
    def avg_pnl(self) -> float:
        """平均盈亏"""
        return self.total_pnl / self.trade_count if self.trade_count > 0 else 0.0
    
    def avg_slippage(self) -> float:
        """平均滑点"""
        return self.total_slippage / self.trade_count if self.trade_count > 0 else 0.0
    
    def adverse_rate(self) -> float:
        """逆向选择率"""
        return self.adverse_selection_count / self.trade_count if self.trade_count > 0 else 0.0
    
    def avg_api_latency(self) -> float:
        """平均 API 延迟"""
        return self.total_api_latency / self.trade_count if self.trade_count > 0 else 0.0


# ============================================================================
# Trade Analytics Engine
# ============================================================================

class TradeAnalytics:
    """
    交易分析引擎
    
    功能：
    1. 实时记录交易数据（< 0.001ms，不阻塞主线程）
    2. 后台分析延迟-盈亏关系
    3. 统计不同延迟区间的表现
    4. 建议最优阈值
    """
    
    def __init__(
        self,
        bucket_size: float = 10.0,  # 延迟区间大小（ms）
        max_queue_size: int = 10000,  # 队列最大长度
        max_history: int = 100000,  # 最多保留的历史记录
    ):
        self.bucket_size = bucket_size
        self.max_queue_size = max_queue_size
        self.max_history = max_history
        
        # 无锁队列（主线程写，后台线程读）
        self._trade_queue: asyncio.Queue[TradeRecord] = asyncio.Queue(maxsize=max_queue_size)
        
        # 历史记录（用于详细分析）
        self._trade_history: deque[TradeRecord] = deque(maxlen=max_history)
        
        # 延迟区间统计
        self._latency_buckets: Dict[int, LatencyBucket] = {}
        
        # 后台任务
        self._analysis_task: Optional[asyncio.Task] = None
        self._running = False
        
        # 性能统计
        self._total_recorded = 0
        self._total_analyzed = 0
        self._queue_full_count = 0
        
        logger.info(
            "trade_analytics_initialized",
            bucket_size=bucket_size,
            max_queue_size=max_queue_size,
            max_history=max_history,
        )
    
    async def start(self) -> None:
        """启动后台分析任务"""
        if self._running:
            return
        
        self._running = True
        self._analysis_task = asyncio.create_task(self._background_analyzer())
        
        logger.info("trade_analytics_started")
    
    async def stop(self) -> None:
        """停止后台分析任务"""
        self._running = False
        
        if self._analysis_task:
            self._analysis_task.cancel()
            try:
                await self._analysis_task
            except asyncio.CancelledError:
                pass
        
        logger.info(
            "trade_analytics_stopped",
            total_recorded=self._total_recorded,
            total_analyzed=self._total_analyzed,
            queue_full_count=self._queue_full_count,
        )
    
    def record_trade(self, trade: TradeRecord) -> None:
        """
        记录交易（主线程调用）
        
        高性能：< 0.001ms，不阻塞
        """
        try:
            self._trade_queue.put_nowait(trade)
            self._total_recorded += 1
        except asyncio.QueueFull:
            # 队列满了就丢弃（保护措施）
            self._queue_full_count += 1
            if self._queue_full_count % 100 == 1:
                logger.warning(
                    "analytics_queue_full",
                    count=self._queue_full_count,
                )
    
    async def _background_analyzer(self) -> None:
        """
        后台分析循环
        
        批量处理交易记录，更新统计数据
        """
        while self._running:
            try:
                # 批量收集交易记录
                trades = []
                
                # 等待第一笔交易（阻塞，不消耗 CPU）
                try:
                    trade = await asyncio.wait_for(
                        self._trade_queue.get(),
                        timeout=1.0,  # 最多等1秒
                    )
                    trades.append(trade)
                except asyncio.TimeoutError:
                    continue
                
                # 批量收集更多交易（非阻塞）
                deadline = time.time() + 0.5  # 最多收集0.5秒
                while len(trades) < 100 and time.time() < deadline:
                    try:
                        trade = self._trade_queue.get_nowait()
                        trades.append(trade)
                    except asyncio.QueueEmpty:
                        break
                
                # 批量分析
                if trades:
                    await self._analyze_batch(trades)
                    self._total_analyzed += len(trades)
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("analytics_background_error", error=str(e))
                await asyncio.sleep(1.0)  # 错误后等待1秒
    
    async def _analyze_batch(self, trades: List[TradeRecord]) -> None:
        """批量分析交易"""
        for trade in trades:
            # 添加到历史
            self._trade_history.append(trade)
            
            # 确定延迟区间
            bucket_key = int(trade.deribit_latency / self.bucket_size)
            
            # 获取或创建区间
            if bucket_key not in self._latency_buckets:
                min_lat = bucket_key * self.bucket_size
                max_lat = (bucket_key + 1) * self.bucket_size
                self._latency_buckets[bucket_key] = LatencyBucket(
                    min_latency=min_lat,
                    max_latency=max_lat,
                )
            
            # 更新统计（O(1) 操作）
            bucket = self._latency_buckets[bucket_key]
            bucket.trade_count += 1
            bucket.total_pnl += trade.pnl
            bucket.total_slippage += trade.slippage
            bucket.total_api_latency += trade.api_latency
            
            if trade.pnl > 0:
                bucket.positive_pnl_count += 1
            elif trade.pnl < 0:
                bucket.negative_pnl_count += 1
            
            if trade.adverse_selection:
                bucket.adverse_selection_count += 1
        
        # 定期日志（每100笔）
        if self._total_analyzed % 100 == 0:
            logger.debug(
                "analytics_batch_processed",
                batch_size=len(trades),
                total_analyzed=self._total_analyzed,
                unique_buckets=len(self._latency_buckets),
            )
    
    def get_latency_performance(self) -> Dict[str, Any]:
        """
        获取延迟性能报告
        
        返回：不同延迟区间的统计数据
        """
        result = {}
        
        for bucket_key in sorted(self._latency_buckets.keys()):
            bucket = self._latency_buckets[bucket_key]
            
            if bucket.trade_count == 0:
                continue
            
            bucket_name = f"{bucket.min_latency:.0f}-{bucket.max_latency:.0f}ms"
            result[bucket_name] = {
                "trades": bucket.trade_count,
                "avg_pnl": bucket.avg_pnl(),
                "total_pnl": bucket.total_pnl,
                "positive_trades": bucket.positive_pnl_count,
                "negative_trades": bucket.negative_pnl_count,
                "avg_slippage": bucket.avg_slippage(),
                "adverse_rate": bucket.adverse_rate(),
                "avg_api_latency": bucket.avg_api_latency(),
            }
        
        return result
    
    def suggest_thresholds(self) -> Dict[str, float]:
        """
        基于历史数据建议最优阈值
        
        返回：建议的防御和停止阈值
        """
        if not self._latency_buckets:
            return {
                "defensive_threshold": 85.0,
                "stop_threshold": 120.0,
                "confidence": "low",
                "reason": "insufficient_data",
            }
        
        # 找出盈亏平衡点
        breakeven_latency = None
        
        for bucket_key in sorted(self._latency_buckets.keys()):
            bucket = self._latency_buckets[bucket_key]
            
            if bucket.trade_count < 10:
                continue
            
            avg_pnl = bucket.avg_pnl()
            
            # 如果平均盈亏变成负数，这就是盈亏平衡点
            if avg_pnl < 0:
                breakeven_latency = bucket.min_latency
                break
        
        if breakeven_latency:
            # 防御阈值：盈亏平衡点的 80%
            defensive = breakeven_latency * 0.8
            # 停止阈值：盈亏平衡点的 100%
            stop = breakeven_latency
            confidence = "high"
            reason = f"breakeven_at_{breakeven_latency:.0f}ms"
        else:
            # 没有找到亏损区间，使用保守估计
            max_latency = max(b.max_latency for b in self._latency_buckets.values())
            defensive = max_latency * 0.7
            stop = max_latency * 0.9
            confidence = "medium"
            reason = "no_negative_pnl_found"
        
        return {
            "defensive_threshold": defensive,
            "stop_threshold": stop,
            "confidence": confidence,
            "reason": reason,
        }
    
    def get_summary(self) -> Dict[str, Any]:
        """获取总体统计摘要"""
        if not self._trade_history:
            return {
                "total_trades": 0,
                "total_pnl": 0.0,
                "message": "no_data",
            }
        
        total_pnl = sum(t.pnl for t in self._trade_history)
        total_trades = len(self._trade_history)
        positive_trades = sum(1 for t in self._trade_history if t.pnl > 0)
        negative_trades = sum(1 for t in self._trade_history if t.pnl < 0)
        adverse_count = sum(1 for t in self._trade_history if t.adverse_selection)
        
        avg_deribit_latency = sum(t.deribit_latency for t in self._trade_history) / total_trades
        avg_api_latency = sum(t.api_latency for t in self._trade_history) / total_trades
        
        return {
            "total_trades": total_trades,
            "total_pnl": total_pnl,
            "avg_pnl": total_pnl / total_trades,
            "positive_trades": positive_trades,
            "negative_trades": negative_trades,
            "win_rate": positive_trades / total_trades if total_trades > 0 else 0.0,
            "adverse_selection_count": adverse_count,
            "adverse_rate": adverse_count / total_trades if total_trades > 0 else 0.0,
            "avg_deribit_latency": avg_deribit_latency,
            "avg_api_latency": avg_api_latency,
            "queue_full_count": self._queue_full_count,
        }
    
    def generate_report(self) -> str:
        """生成详细报告（Markdown 格式）"""
        summary = self.get_summary()
        performance = self.get_latency_performance()
        thresholds = self.suggest_thresholds()
        
        lines = [
            "# 📊 Iron Dome 交易分析报告",
            "",
            "## 总体统计",
            f"- 总交易数: **{summary.get('total_trades', 0)}**",
            f"- 总盈亏: **${summary.get('total_pnl', 0.0):+,.2f}**",
            f"- 平均盈亏: **${summary.get('avg_pnl', 0.0):+,.4f}**/笔",
            f"- 胜率: **{summary.get('win_rate', 0.0)*100:.1f}%**",
            f"- 逆向选择率: **{summary.get('adverse_rate', 0.0)*100:.1f}%**",
            f"- 平均 Deribit 延迟: **{summary.get('avg_deribit_latency', 0.0):.1f}ms**",
            f"- 平均 API 延迟: **{summary.get('avg_api_latency', 0.0):.1f}ms**",
            "",
            "## 延迟性能分析",
            "",
            "| 延迟区间 | 交易数 | 平均盈亏 | 总盈亏 | 胜率 | 逆选率 | 平均API延迟 |",
            "|---------|--------|---------|--------|------|--------|------------|",
        ]
        
        for bucket_name, stats in performance.items():
            win_rate = stats['positive_trades'] / stats['trades'] * 100 if stats['trades'] > 0 else 0
            lines.append(
                f"| {bucket_name} | {stats['trades']} | "
                f"${stats['avg_pnl']:+.4f} | ${stats['total_pnl']:+.2f} | "
                f"{win_rate:.1f}% | {stats['adverse_rate']*100:.1f}% | "
                f"{stats['avg_api_latency']:.1f}ms |"
            )
        
        lines.extend([
            "",
            "## 建议阈值",
            f"- 防御模式阈值: **{thresholds['defensive_threshold']:.0f}ms**",
            f"- 停止模式阈值: **{thresholds['stop_threshold']:.0f}ms**",
            f"- 置信度: **{thresholds['confidence']}**",
            f"- 依据: {thresholds['reason']}",
            "",
        ])
        
        return "\n".join(lines)


# Export
__all__ = [
    "TradeAnalytics",
    "TradeRecord",
    "LatencyBucket",
]
