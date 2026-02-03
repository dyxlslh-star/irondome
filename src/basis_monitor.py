"""
Iron Dome V6.7 - Basis Monitor
GodsEye 2.0 Architecture

基差监控Dashboard - 实时监控多数据源之间的价差
"""

from __future__ import annotations

import time
from collections import defaultdict, deque
from dataclasses import dataclass
from typing import Deque, Dict, List, Optional

import structlog

logger = structlog.get_logger(__name__)


@dataclass
class CrossBasisSnapshot:
    """交叉基差快照"""
    timestamp: float
    basis_type: str  # e.g., "coinbase_vs_binance"
    basis_value: float
    source_a_price: float
    source_b_price: float


class BasisMonitor:
    """
    基差监控器
    
    功能：
    1. 监控所有数据源之间的交叉基差
    2. 检测异常基差（API故障、市场失衡）
    3. 生成警报和可视化数据
    """
    
    def __init__(self):
        """Initialize basis monitor."""
        self.sources: Dict[str, tuple[float, float]] = {
            # source_name: (price, timestamp)
            'coinbase_spot': (0.0, 0.0),
            'binance_spot': (0.0, 0.0),
            'bitstamp_spot': (0.0, 0.0),
        }
        
        # 基差历史（用于趋势分析）
        self.basis_history: Dict[str, Deque[CrossBasisSnapshot]] = defaultdict(
            lambda: deque(maxlen=500)
        )
        
        # 警报阈值
        self.thresholds = {
            'spot_vs_spot': {
                'warning': 30.0,  # $30 between any two spots
                'critical': 50.0,  # $50 between any two spots
            },
        }
        
        logger.info("basis_monitor_initialized")
    
    def update(self, source: str, price: float, timestamp: Optional[float] = None):
        """
        更新单个数据源的价格
        
        Args:
            source: 数据源名称
            price: 价格
            timestamp: 时间戳（可选）
        """
        if timestamp is None:
            timestamp = time.time()
        
        self.sources[source] = (price, timestamp)
        
        # 每次更新后重新计算交叉基差
        self._calculate_cross_basis()
    
    def _calculate_cross_basis(self):
        """计算所有数据源之间的交叉基差"""
        now = time.time()
        sources_list = list(self.sources.keys())
        
        # 计算所有组合的基差
        for i in range(len(sources_list)):
            for j in range(i + 1, len(sources_list)):
                source_a = sources_list[i]
                source_b = sources_list[j]
                
                price_a, ts_a = self.sources[source_a]
                price_b, ts_b = self.sources[source_b]
                
                # 检查数据新鲜度（5秒内）
                if (now - ts_a) > 5.0 or (now - ts_b) > 5.0:
                    continue
                
                if price_a <= 0 or price_b <= 0:
                    continue
                
                # 计算基差
                basis = price_a - price_b
                basis_type = f"{source_a}_vs_{source_b}"
                
                # 记录快照
                snapshot = CrossBasisSnapshot(
                    timestamp=now,
                    basis_type=basis_type,
                    basis_value=basis,
                    source_a_price=price_a,
                    source_b_price=price_b,
                )
                self.basis_history[basis_type].append(snapshot)
    
    def get_cross_basis(self) -> Dict[str, float]:
        """
        获取当前所有交叉基差
        
        Returns:
            基差字典 {basis_type: basis_value}
        """
        results = {}
        
        for basis_type, history in self.basis_history.items():
            if history:
                # 返回最新的基差值
                results[basis_type] = history[-1].basis_value
        
        return results
    
    def check_alarms(self) -> List[str]:
        """
        检查基差警报
        
        Returns:
            警报消息列表
        """
        alarms = []
        cross_basis = self.get_cross_basis()
        
        for basis_type, basis_value in cross_basis.items():
            abs_basis = abs(basis_value)
            
            # Critical alarm ($50)
            if abs_basis > self.thresholds['spot_vs_spot']['critical']:
                alarms.append(
                    f"🚨 CRITICAL: {basis_type} basis=${basis_value:+.2f} "
                    f"(threshold=${self.thresholds['spot_vs_spot']['critical']:.0f})"
                )
                logger.error(
                    "basis_alarm_critical",
                    basis_type=basis_type,
                    basis=basis_value,
                    threshold=self.thresholds['spot_vs_spot']['critical']
                )
            
            # Warning alarm ($30)
            elif abs_basis > self.thresholds['spot_vs_spot']['warning']:
                alarms.append(
                    f"⚠️ WARNING: {basis_type} basis=${basis_value:+.2f} "
                    f"(threshold=${self.thresholds['spot_vs_spot']['warning']:.0f})"
                )
                logger.warning(
                    "basis_alarm_warning",
                    basis_type=basis_type,
                    basis=basis_value,
                    threshold=self.thresholds['spot_vs_spot']['warning']
                )
        
        return alarms
    
    def get_statistics(self, basis_type: str) -> Dict[str, float]:
        """
        获取特定基差类型的统计信息
        
        Args:
            basis_type: 基差类型，例如 "coinbase_spot_vs_binance_spot"
            
        Returns:
            统计指标字典
        """
        history = self.basis_history.get(basis_type, [])
        
        if not history:
            return {}
        
        basis_values = [s.basis_value for s in history]
        
        import numpy as np
        
        return {
            'current': basis_values[-1] if basis_values else 0.0,
            'mean': float(np.mean(basis_values)),
            'std': float(np.std(basis_values)),
            'min': float(np.min(basis_values)),
            'max': float(np.max(basis_values)),
            'median': float(np.median(basis_values)),
            'samples': len(basis_values),
        }
    
    def get_dashboard_data(self) -> Dict:
        """
        获取Dashboard可视化数据
        
        Returns:
            完整的监控数据
        """
        cross_basis = self.get_cross_basis()
        alarms = self.check_alarms()
        
        # 获取每个基差类型的统计
        statistics = {}
        for basis_type in self.basis_history.keys():
            statistics[basis_type] = self.get_statistics(basis_type)
        
        # 数据源状态
        source_states = {}
        now = time.time()
        for source, (price, ts) in self.sources.items():
            age = now - ts if ts > 0 else -1
            source_states[source] = {
                'price': price,
                'age_seconds': age,
                'is_fresh': age < 5.0 if age > 0 else False,
            }
        
        return {
            'cross_basis': cross_basis,
            'statistics': statistics,
            'alarms': alarms,
            'source_states': source_states,
            'timestamp': now,
        }
    
    def format_report(self) -> str:
        """
        格式化文本报告（用于Telegram）
        
        Returns:
            格式化的文本报告
        """
        dashboard = self.get_dashboard_data()
        
        lines = ["📊 **Basis Monitor Report**\n"]
        
        # 数据源状态
        lines.append("**Data Sources:**")
        for source, state in dashboard['source_states'].items():
            status = "✅" if state['is_fresh'] else "❌"
            lines.append(
                f"{status} {source}: ${state['price']:.2f} "
                f"(age: {state['age_seconds']:.1f}s)"
            )
        
        lines.append("\n**Cross Basis:**")
        for basis_type, basis_value in dashboard['cross_basis'].items():
            # 简化显示
            display_name = basis_type.replace("_spot", "").replace("_vs_", " vs ")
            lines.append(f"  {display_name}: ${basis_value:+.2f}")
        
        # 警报
        if dashboard['alarms']:
            lines.append("\n**Alarms:**")
            for alarm in dashboard['alarms']:
                lines.append(f"  {alarm}")
        else:
            lines.append("\n✅ All basis within normal range")
        
        return "\n".join(lines)
