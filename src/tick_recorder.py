"""
Iron Dome V7.0 - Tick Recorder (Black Box)
高性能Tick级数据记录器

作用：
1. 记录每一个报价决策的输入和输出
2. 用于回测、参数优化、事故调查
3. 异步写入，对主循环零影响

性能目标：
- 写入延迟：<0.1ms
- 磁盘占用：gzip压缩，~10MB/天
- 内存占用：<5MB（缓冲区）

数据格式：CSV + gzip
- 每天一个文件：ticks_YYYYMMDD.csv.gz
- 自动轮转
- 批量写入（每100条或每秒）
"""

from __future__ import annotations

import gzip
import csv
import asyncio
import time
from pathlib import Path
from dataclasses import dataclass, asdict
from typing import Optional, List, Deque
from collections import deque
from datetime import datetime

import structlog

logger = structlog.get_logger(__name__)


# ============================================================================
# Data Structures
# ============================================================================

@dataclass
class TickRecord:
    """
    单个Tick记录
    
    设计原则：
    1. 记录决策的"输入"（市场数据）
    2. 记录决策的"输出"（我的报价）
    3. 记录结果（是否成交）
    """
    # 时间戳（微秒级）
    timestamp: float
    
    # 数据源（GodsEye 2.0）
    binance_price: float
    coinbase_price: float
    fused_price: float  # 融合后的价格
    basis: float  # Coinbase - Binance
    
    # 市场状态（Polymarket订单簿）
    best_yes_bid: float
    best_yes_ask: float
    best_no_bid: float
    best_no_ask: float
    
    # 我的报价（决策输出）
    my_yes_bid: float
    my_yes_ask: float
    my_no_bid: float
    my_no_ask: float
    my_spread_bps: int
    
    # 定价引擎状态
    pricing_engine: str  # "V1" or "V2"
    yes_prob: float  # Black-Scholes计算的概率
    volatility: float
    time_to_expiry: int  # 秒
    
    # [V6.7 Phase 2] V2引擎专用字段
    gamma_factor: float  # Gamma保护倍数
    pricing_zone: str  # DEEP_OTM / MODERATE_OTM / ATM_CORE
    rebate_bps: int  # 动态返佣
    
    # 持仓
    yes_position: float
    no_position: float
    
    # 成交事件（最重要）
    fill_event: str  # "" = 无成交, "YES_BID_FILLED", "NO_ASK_FILLED", etc.
    fill_amount: float  # 成交数量
    fill_price: float  # 成交价格
    
    # 风控状态
    guard_mode: str  # NORMAL / DEFENSIVE / HALTED
    circuit_breaker_state: str  # NORMAL / WARNING / TRIPPED
    
    # 性能指标
    latency_ms: float  # 从数据到报价的延迟
    

# ============================================================================
# Tick Recorder
# ============================================================================

class TickRecorder:
    """
    异步Tick记录器
    
    性能优化：
    1. 批量写入（每100条或每1秒）
    2. gzip压缩（减少90%磁盘占用）
    3. 异步IO（不阻塞主循环）
    4. 内存缓冲区（避免频繁磁盘访问）
    
    使用方式：
        recorder = TickRecorder()
        await recorder.start()
        
        # 主循环中
        recorder.record(tick_record)
        
        await recorder.stop()
    """
    
    def __init__(
        self,
        data_dir: str = "data/ticks",
        batch_size: int = 100,
        flush_interval: float = 1.0,
        compression_level: int = 6,
        enabled: bool = True,
    ):
        """
        Initialize tick recorder.
        
        Args:
            data_dir: 数据目录
            batch_size: 批量写入大小
            flush_interval: 强制flush间隔（秒）
            compression_level: gzip压缩级别（1-9，6为平衡）
            enabled: 是否启用（方便测试时关闭）
        """
        self.data_dir = Path(data_dir)
        self.batch_size = batch_size
        self.flush_interval = flush_interval
        self.compression_level = compression_level
        self.enabled = enabled
        
        # 内存缓冲区
        self.buffer: Deque[TickRecord] = deque(maxlen=10000)
        
        # 文件句柄
        self.current_file: Optional[gzip.GzipFile] = None
        self.current_writer: Optional[csv.DictWriter] = None
        self.current_date: Optional[str] = None
        
        # 统计
        self.records_written = 0
        self.records_buffered = 0
        self.last_flush_time = time.time()
        self.bytes_written = 0
        
        # 后台任务
        self._flush_task: Optional[asyncio.Task] = None
        self._running = False
        
        logger.info(
            "tick_recorder_initialized",
            data_dir=str(self.data_dir),
            batch_size=self.batch_size,
            flush_interval=self.flush_interval,
            enabled=self.enabled,
        )
    
    async def start(self) -> None:
        """启动记录器"""
        if not self.enabled:
            logger.info("tick_recorder_disabled")
            return
        
        # 创建数据目录
        self.data_dir.mkdir(parents=True, exist_ok=True)
        
        # 打开今天的文件
        self._open_today_file()
        
        # 启动后台flush任务
        self._running = True
        self._flush_task = asyncio.create_task(self._auto_flush_loop())
        
        logger.info(
            "tick_recorder_started",
            file=self.current_file.name if self.current_file else None,
        )
    
    async def stop(self) -> None:
        """停止记录器"""
        if not self.enabled:
            return
        
        self._running = False
        
        # 停止后台任务
        if self._flush_task:
            self._flush_task.cancel()
            try:
                await self._flush_task
            except asyncio.CancelledError:
                pass
        
        # Flush所有剩余数据
        await self._flush_buffer()
        
        # 关闭文件
        if self.current_file:
            self.current_file.close()
            self.current_file = None
            self.current_writer = None
        
        logger.info(
            "tick_recorder_stopped",
            records_written=self.records_written,
            bytes_written=self.bytes_written,
        )
    
    def record(self, tick: TickRecord) -> None:
        """
        记录一个Tick（同步调用，立即返回）
        
        Args:
            tick: Tick记录
        """
        if not self.enabled:
            return
        
        # 添加到缓冲区
        self.buffer.append(tick)
        self.records_buffered += 1
        
        # 如果缓冲区达到批量大小，触发异步flush
        if len(self.buffer) >= self.batch_size:
            # 不等待，让后台任务处理
            pass
    
    async def _auto_flush_loop(self) -> None:
        """后台自动flush循环"""
        while self._running:
            try:
                # 检查是否需要flush
                now = time.time()
                elapsed = now - self.last_flush_time
                
                should_flush = (
                    len(self.buffer) >= self.batch_size or
                    (len(self.buffer) > 0 and elapsed >= self.flush_interval)
                )
                
                if should_flush:
                    await self._flush_buffer()
                
                # 检查是否需要日志轮转（新的一天）
                today = datetime.now().strftime("%Y%m%d")
                if today != self.current_date:
                    logger.info("tick_recorder_rotating_log", new_date=today)
                    if self.current_file:
                        self.current_file.close()
                    self._open_today_file()
                
                # 休眠一段时间
                await asyncio.sleep(0.1)
                
            except Exception as e:
                logger.error("tick_recorder_flush_error", error=str(e))
                await asyncio.sleep(1)
    
    async def _flush_buffer(self) -> None:
        """将缓冲区数据写入磁盘"""
        if not self.buffer:
            return
        
        # 批量取出数据（避免在写入时阻塞record调用）
        batch: List[TickRecord] = []
        while self.buffer and len(batch) < self.batch_size:
            batch.append(self.buffer.popleft())
        
        if not batch:
            return
        
        # 异步写入（在线程池中执行，避免阻塞事件循环）
        await asyncio.get_event_loop().run_in_executor(
            None,
            self._write_batch,
            batch
        )
        
        self.last_flush_time = time.time()
    
    def _write_batch(self, batch: List[TickRecord]) -> None:
        """同步写入一批数据（在线程池中执行）"""
        if not self.current_writer:
            logger.warning("tick_recorder_no_writer")
            return
        
        try:
            # 写入所有记录
            for tick in batch:
                self.current_writer.writerow(asdict(tick))
            
            # 记录统计
            self.records_written += len(batch)
            
            # 每1000条记录后刷新一次文件
            if self.records_written % 1000 == 0:
                self.current_file.flush()
                self.bytes_written = self.current_file.tell()
                
                logger.debug(
                    "tick_recorder_flushed",
                    records_written=self.records_written,
                    bytes_written=self.bytes_written,
                    compression_ratio=f"{self.records_written * 200 / max(1, self.bytes_written):.1f}x",
                )
        
        except Exception as e:
            logger.error("tick_recorder_write_error", error=str(e))
    
    def _open_today_file(self) -> None:
        """打开今天的CSV文件"""
        today = datetime.now().strftime("%Y%m%d")
        self.current_date = today
        
        filepath = self.data_dir / f"ticks_{today}.csv.gz"
        
        # 检查文件是否已存在（决定是否写入header）
        file_exists = filepath.exists()
        
        # 打开文件（追加模式）
        self.current_file = gzip.open(
            filepath,
            mode="at",
            compresslevel=self.compression_level,
            encoding="utf-8",
        )
        
        # 创建CSV writer
        fieldnames = list(TickRecord.__annotations__.keys())
        self.current_writer = csv.DictWriter(
            self.current_file,
            fieldnames=fieldnames,
        )
        
        # 如果是新文件，写入header
        if not file_exists:
            self.current_writer.writeheader()
            logger.info(
                "tick_recorder_new_file",
                file=str(filepath),
                fieldnames=len(fieldnames),
            )
    
    def get_stats(self) -> dict:
        """获取统计信息"""
        return {
            "enabled": self.enabled,
            "records_written": self.records_written,
            "records_buffered": len(self.buffer),
            "bytes_written": self.bytes_written,
            "current_file": str(self.current_file.name) if self.current_file else None,
            "compression_ratio": f"{self.records_written * 200 / max(1, self.bytes_written):.1f}x",
        }


# ============================================================================
# Helper Functions
# ============================================================================

def create_tick_record(
    timestamp: float,
    # Market data
    binance_price: float,
    coinbase_price: float,
    fused_price: float,
    basis: float,
    # Orderbook
    best_yes_bid: float,
    best_yes_ask: float,
    best_no_bid: float,
    best_no_ask: float,
    # My quotes
    my_yes_bid: float,
    my_yes_ask: float,
    my_no_bid: float,
    my_no_ask: float,
    my_spread_bps: int,
    # Pricing engine
    pricing_engine: str,
    yes_prob: float,
    volatility: float,
    time_to_expiry: int,
    gamma_factor: float,
    pricing_zone: str,
    rebate_bps: int,
    # Position
    yes_position: float,
    no_position: float,
    # Fill event
    fill_event: str = "",
    fill_amount: float = 0.0,
    fill_price: float = 0.0,
    # Risk
    guard_mode: str = "NORMAL",
    circuit_breaker_state: str = "NORMAL",
    # Performance
    latency_ms: float = 0.0,
) -> TickRecord:
    """
    创建TickRecord的辅助函数（简化调用）
    """
    return TickRecord(
        timestamp=timestamp,
        binance_price=binance_price,
        coinbase_price=coinbase_price,
        fused_price=fused_price,
        basis=basis,
        best_yes_bid=best_yes_bid,
        best_yes_ask=best_yes_ask,
        best_no_bid=best_no_bid,
        best_no_ask=best_no_ask,
        my_yes_bid=my_yes_bid,
        my_yes_ask=my_yes_ask,
        my_no_bid=my_no_bid,
        my_no_ask=my_no_ask,
        my_spread_bps=my_spread_bps,
        pricing_engine=pricing_engine,
        yes_prob=yes_prob,
        volatility=volatility,
        time_to_expiry=time_to_expiry,
        gamma_factor=gamma_factor,
        pricing_zone=pricing_zone,
        rebate_bps=rebate_bps,
        yes_position=yes_position,
        no_position=no_position,
        fill_event=fill_event,
        fill_amount=fill_amount,
        fill_price=fill_price,
        guard_mode=guard_mode,
        circuit_breaker_state=circuit_breaker_state,
        latency_ms=latency_ms,
    )
