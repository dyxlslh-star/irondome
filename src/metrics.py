"""
Iron Dome V6.6 - Performance Metrics Module
实时延迟监控和性能统计
"""

from __future__ import annotations

import time
import statistics
from collections import deque
from dataclasses import dataclass, field
from typing import Dict, Optional, Deque
import structlog

logger = structlog.get_logger(__name__)


@dataclass
class LatencyBucket:
    """延迟数据桶"""
    samples: Deque[float] = field(default_factory=lambda: deque(maxlen=1000))
    
    def add(self, latency_ms: float) -> None:
        self.samples.append(latency_ms)
    
    def get_stats(self) -> Dict:
        if not self.samples:
            return {"count": 0}
        
        samples = list(self.samples)
        return {
            "count": len(samples),
            "min": min(samples),
            "max": max(samples),
            "avg": statistics.mean(samples),
            "median": statistics.median(samples),
            "p95": sorted(samples)[int(len(samples) * 0.95)] if len(samples) >= 20 else max(samples),
            "p99": sorted(samples)[int(len(samples) * 0.99)] if len(samples) >= 100 else max(samples),
        }


class PerformanceMetrics:
    """
    性能指标收集器
    
    追踪:
    - 订单签名延迟
    - 订单提交延迟 (网络)
    - 总订单延迟
    - 定价计算延迟
    - Guard 检查延迟
    """
    
    def __init__(self):
        self._buckets: Dict[str, LatencyBucket] = {
            "order_sign": LatencyBucket(),
            "order_post": LatencyBucket(),
            "order_total": LatencyBucket(),
            "quote_pair_total": LatencyBucket(),
            "pricing": LatencyBucket(),
            "guard_check": LatencyBucket(),
            "market_data": LatencyBucket(),
        }
        
        self._counters: Dict[str, int] = {
            "orders_placed": 0,
            "orders_failed": 0,
            "orders_cancelled": 0,
            "guard_triggers": 0,
        }
        
        self._start_time = time.time()
    
    def record_latency(self, metric: str, latency_ms: float) -> None:
        """记录延迟样本"""
        if metric in self._buckets:
            self._buckets[metric].add(latency_ms)
    
    def increment(self, counter: str, amount: int = 1) -> None:
        """增加计数器"""
        if counter in self._counters:
            self._counters[counter] += amount
    
    def get_stats(self, metric: str) -> Optional[Dict]:
        """获取指定指标的统计"""
        if metric in self._buckets:
            return self._buckets[metric].get_stats()
        return None
    
    def get_all_stats(self) -> Dict:
        """获取所有统计"""
        return {
            "uptime_seconds": time.time() - self._start_time,
            "latencies": {
                name: bucket.get_stats() 
                for name, bucket in self._buckets.items()
            },
            "counters": self._counters.copy(),
        }
    
    def print_report(self) -> None:
        """打印性能报告"""
        stats = self.get_all_stats()
        uptime = stats["uptime_seconds"]
        
        print("\n" + "=" * 60)
        print("PERFORMANCE REPORT")
        print("=" * 60)
        print(f"Uptime: {uptime:.1f}s")
        print()
        
        print("LATENCIES (ms):")
        print("-" * 60)
        print(f"{'Metric':<20} {'Count':>8} {'Min':>8} {'Avg':>8} {'P95':>8} {'Max':>8}")
        print("-" * 60)
        
        for name, bucket_stats in stats["latencies"].items():
            if bucket_stats["count"] > 0:
                print(f"{name:<20} {bucket_stats['count']:>8} "
                      f"{bucket_stats['min']:>8.1f} {bucket_stats['avg']:>8.1f} "
                      f"{bucket_stats.get('p95', 0):>8.1f} {bucket_stats['max']:>8.1f}")
        
        print()
        print("COUNTERS:")
        print("-" * 60)
        for name, value in stats["counters"].items():
            print(f"  {name}: {value}")
        
        # 50ms 目标分析
        order_stats = stats["latencies"].get("order_total", {})
        if order_stats.get("count", 0) > 0:
            print()
            print("50ms TARGET ANALYSIS:")
            print("-" * 60)
            avg = order_stats["avg"]
            p95 = order_stats.get("p95", avg)
            
            if avg <= 50:
                print(f"  ✅ Average latency: {avg:.1f}ms (UNDER 50ms)")
            else:
                print(f"  ❌ Average latency: {avg:.1f}ms (OVER 50ms by {avg-50:.1f}ms)")
            
            if p95 <= 50:
                print(f"  ✅ P95 latency: {p95:.1f}ms (UNDER 50ms)")
            else:
                print(f"  ❌ P95 latency: {p95:.1f}ms (OVER 50ms by {p95-50:.1f}ms)")
        
        print("=" * 60)


# ============================================================================
# Order Execution Profiling (V6.6.1)
# ============================================================================

@dataclass
class OrderExecutionTrace:
    """
    订单执行轨迹 (V6.6.1)
    
    记录订单从生成到响应的完整时间线，用于识别延迟瓶颈。
    所有时间戳使用 time.perf_counter() 以获得微秒级精度。
    """
    order_id: str
    token_id: str
    side: str  # "BUY" or "SELL"
    price: float
    size: float
    
    # 时间戳 (perf_counter)
    t_quote_generated: float = 0.0    # 报价生成时间
    t_sign_start: float = 0.0         # 签名开始时间
    t_sign_end: float = 0.0           # 签名完成时间
    t_post_start: float = 0.0         # HTTP POST 开始时间
    t_post_end: float = 0.0           # HTTP POST 响应时间
    t_order_confirmed: float = 0.0    # 订单确认时间
    
    # 计算延迟 (毫秒)
    @property
    def sign_latency_ms(self) -> float:
        """签名计算延迟"""
        if self.t_sign_end > 0 and self.t_sign_start > 0:
            return (self.t_sign_end - self.t_sign_start) * 1000
        return 0.0
    
    @property
    def network_latency_ms(self) -> float:
        """网络往返延迟"""
        if self.t_post_end > 0 and self.t_post_start > 0:
            return (self.t_post_end - self.t_post_start) * 1000
        return 0.0
    
    @property
    def total_latency_ms(self) -> float:
        """总延迟 (从报价生成到订单确认)"""
        if self.t_order_confirmed > 0 and self.t_quote_generated > 0:
            return (self.t_order_confirmed - self.t_quote_generated) * 1000
        return 0.0
    
    @property
    def pre_sign_latency_ms(self) -> float:
        """签名前准备延迟"""
        if self.t_sign_start > 0 and self.t_quote_generated > 0:
            return (self.t_sign_start - self.t_quote_generated) * 1000
        return 0.0
    
    def to_dict(self) -> Dict:
        """转换为字典"""
        return {
            "order_id": self.order_id,
            "token_id": self.token_id[:8] + "..." if len(self.token_id) > 8 else self.token_id,
            "side": self.side,
            "price": self.price,
            "size": self.size,
            "latencies_ms": {
                "pre_sign": round(self.pre_sign_latency_ms, 3),
                "sign": round(self.sign_latency_ms, 3),
                "network": round(self.network_latency_ms, 3),
                "total": round(self.total_latency_ms, 3),
            }
        }


class ExecutionProfiler:
    """
    订单执行分析器 (V6.6.1)
    
    收集和分析订单执行轨迹，帮助识别延迟瓶颈：
    - 签名计算延迟
    - 网络往返延迟
    - Polymarket 处理延迟
    """
    
    def __init__(self, max_traces: int = 500):
        self._traces: Deque[OrderExecutionTrace] = deque(maxlen=max_traces)
        self._active_traces: Dict[str, OrderExecutionTrace] = {}  # order_id -> trace
        
        # 分类统计
        self._sign_latencies: Deque[float] = deque(maxlen=1000)
        self._network_latencies: Deque[float] = deque(maxlen=1000)
        self._total_latencies: Deque[float] = deque(maxlen=1000)
        
        logger.info("execution_profiler_initialized", max_traces=max_traces)
    
    def start_trace(
        self,
        order_id: str,
        token_id: str,
        side: str,
        price: float,
        size: float,
    ) -> OrderExecutionTrace:
        """
        开始追踪订单执行。
        
        Args:
            order_id: 临时订单ID (可以是UUID)
            token_id: 代币ID
            side: 买卖方向
            price: 价格
            size: 数量
            
        Returns:
            OrderExecutionTrace 对象
        """
        trace = OrderExecutionTrace(
            order_id=order_id,
            token_id=token_id,
            side=side,
            price=price,
            size=size,
            t_quote_generated=time.perf_counter(),
        )
        self._active_traces[order_id] = trace
        return trace
    
    def mark_sign_start(self, order_id: str) -> None:
        """标记签名开始"""
        if order_id in self._active_traces:
            self._active_traces[order_id].t_sign_start = time.perf_counter()
    
    def mark_sign_end(self, order_id: str) -> None:
        """标记签名完成"""
        if order_id in self._active_traces:
            self._active_traces[order_id].t_sign_end = time.perf_counter()
    
    def mark_post_start(self, order_id: str) -> None:
        """标记 HTTP POST 开始"""
        if order_id in self._active_traces:
            self._active_traces[order_id].t_post_start = time.perf_counter()
    
    def mark_post_end(self, order_id: str) -> None:
        """标记 HTTP POST 响应"""
        if order_id in self._active_traces:
            self._active_traces[order_id].t_post_end = time.perf_counter()
    
    def complete_trace(self, order_id: str, final_order_id: Optional[str] = None) -> Optional[OrderExecutionTrace]:
        """
        完成订单追踪。
        
        Args:
            order_id: 临时订单ID
            final_order_id: 实际订单ID (如果不同)
            
        Returns:
            完成的 OrderExecutionTrace
        """
        if order_id not in self._active_traces:
            return None
        
        trace = self._active_traces.pop(order_id)
        trace.t_order_confirmed = time.perf_counter()
        
        if final_order_id:
            trace.order_id = final_order_id
        
        # 记录到历史
        self._traces.append(trace)
        
        # 更新分类统计
        if trace.sign_latency_ms > 0:
            self._sign_latencies.append(trace.sign_latency_ms)
        if trace.network_latency_ms > 0:
            self._network_latencies.append(trace.network_latency_ms)
        if trace.total_latency_ms > 0:
            self._total_latencies.append(trace.total_latency_ms)
        
        # 记录到全局指标
        get_metrics().record_latency("order_sign", trace.sign_latency_ms)
        get_metrics().record_latency("order_post", trace.network_latency_ms)
        get_metrics().record_latency("order_total", trace.total_latency_ms)
        
        logger.debug(
            "execution_trace_complete",
            order_id=trace.order_id[:16] + "..." if len(trace.order_id) > 16 else trace.order_id,
            sign_ms=f"{trace.sign_latency_ms:.2f}",
            network_ms=f"{trace.network_latency_ms:.2f}",
            total_ms=f"{trace.total_latency_ms:.2f}",
        )
        
        return trace
    
    def cancel_trace(self, order_id: str) -> None:
        """取消追踪 (订单失败时)"""
        self._active_traces.pop(order_id, None)
    
    def get_latency_breakdown(self) -> Dict:
        """
        获取延迟分解统计。
        
        Returns:
            各阶段延迟的统计信息
        """
        def calc_stats(samples: Deque[float]) -> Dict:
            if not samples:
                return {"count": 0}
            s = list(samples)
            return {
                "count": len(s),
                "min": round(min(s), 2),
                "max": round(max(s), 2),
                "avg": round(statistics.mean(s), 2),
                "median": round(statistics.median(s), 2),
                "p95": round(sorted(s)[int(len(s) * 0.95)], 2) if len(s) >= 20 else round(max(s), 2),
            }
        
        return {
            "sign": calc_stats(self._sign_latencies),
            "network": calc_stats(self._network_latencies),
            "total": calc_stats(self._total_latencies),
        }
    
    def get_recent_traces(self, count: int = 10) -> List[Dict]:
        """
        获取最近的执行轨迹。
        
        Args:
            count: 返回数量
            
        Returns:
            轨迹列表
        """
        recent = list(self._traces)[-count:]
        return [t.to_dict() for t in recent]
    
    def identify_bottleneck(self) -> str:
        """
        识别主要延迟瓶颈。
        
        Returns:
            瓶颈描述
        """
        breakdown = self.get_latency_breakdown()
        
        if breakdown["total"]["count"] < 10:
            return "样本不足，无法分析"
        
        sign_avg = breakdown["sign"].get("avg", 0)
        network_avg = breakdown["network"].get("avg", 0)
        total_avg = breakdown["total"].get("avg", 0)
        
        if total_avg <= 50:
            return f"✅ 总延迟 {total_avg:.1f}ms 符合 50ms 目标"
        
        # 计算各阶段占比
        if total_avg > 0:
            sign_pct = (sign_avg / total_avg) * 100
            network_pct = (network_avg / total_avg) * 100
            other_pct = 100 - sign_pct - network_pct
            
            bottleneck = max(
                ("签名计算", sign_pct, sign_avg),
                ("网络往返", network_pct, network_avg),
                ("其他处理", other_pct, total_avg - sign_avg - network_avg),
                key=lambda x: x[1]
            )
            
            return f"❌ 主要瓶颈: {bottleneck[0]} ({bottleneck[1]:.1f}%, {bottleneck[2]:.1f}ms)"
        
        return "无法确定瓶颈"
    
    def print_profiling_report(self) -> None:
        """打印详细的性能分析报告"""
        breakdown = self.get_latency_breakdown()
        
        print("\n" + "=" * 60)
        print("ORDER EXECUTION PROFILING REPORT (V6.6.1)")
        print("=" * 60)
        
        print("\nLATENCY BREAKDOWN (ms):")
        print("-" * 60)
        print(f"{'Stage':<15} {'Count':>8} {'Min':>8} {'Avg':>8} {'P95':>8} {'Max':>8}")
        print("-" * 60)
        
        for stage, stats in breakdown.items():
            if stats["count"] > 0:
                print(f"{stage:<15} {stats['count']:>8} "
                      f"{stats['min']:>8.2f} {stats['avg']:>8.2f} "
                      f"{stats.get('p95', 0):>8.2f} {stats['max']:>8.2f}")
        
        print("\nBOTTLENECK ANALYSIS:")
        print("-" * 60)
        print(f"  {self.identify_bottleneck()}")
        
        print("\nRECENT TRACES:")
        print("-" * 60)
        for trace in self.get_recent_traces(5):
            lat = trace["latencies_ms"]
            print(f"  {trace['side']:<4} @ {trace['price']:.4f}: "
                  f"sign={lat['sign']:.1f}ms, net={lat['network']:.1f}ms, total={lat['total']:.1f}ms")
        
        print("=" * 60)


# 全局分析器实例
_profiler: Optional[ExecutionProfiler] = None


def get_profiler() -> ExecutionProfiler:
    """获取全局执行分析器实例"""
    global _profiler
    if _profiler is None:
        _profiler = ExecutionProfiler()
    return _profiler


# 全局指标实例
_metrics: Optional[PerformanceMetrics] = None


def get_metrics() -> PerformanceMetrics:
    """获取全局指标实例"""
    global _metrics
    if _metrics is None:
        _metrics = PerformanceMetrics()
    return _metrics


class LatencyTimer:
    """
    延迟计时器上下文管理器
    
    用法:
        with LatencyTimer("order_total"):
            await place_order()
    """
    
    def __init__(self, metric: str, log: bool = False):
        self.metric = metric
        self.log = log
        self.start_time: float = 0
        self.elapsed_ms: float = 0
    
    def __enter__(self):
        self.start_time = time.perf_counter()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.elapsed_ms = (time.perf_counter() - self.start_time) * 1000
        get_metrics().record_latency(self.metric, self.elapsed_ms)
        
        if self.log:
            logger.debug(
                "latency_recorded",
                metric=self.metric,
                elapsed_ms=f"{self.elapsed_ms:.2f}",
            )
        
        return False


class AsyncLatencyTimer:
    """
    异步延迟计时器
    
    用法:
        async with AsyncLatencyTimer("order_total"):
            await place_order()
    """
    
    def __init__(self, metric: str, log: bool = False):
        self.metric = metric
        self.log = log
        self.start_time: float = 0
        self.elapsed_ms: float = 0
    
    async def __aenter__(self):
        self.start_time = time.perf_counter()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        self.elapsed_ms = (time.perf_counter() - self.start_time) * 1000
        get_metrics().record_latency(self.metric, self.elapsed_ms)
        
        if self.log:
            logger.debug(
                "latency_recorded",
                metric=self.metric,
                elapsed_ms=f"{self.elapsed_ms:.2f}",
            )
        
        return False


# Export
__all__ = [
    "PerformanceMetrics",
    "get_metrics",
    "LatencyTimer",
    "AsyncLatencyTimer",
    "LatencyBucket",
    # V6.6.1 Execution Profiling
    "OrderExecutionTrace",
    "ExecutionProfiler",
    "get_profiler",
]
