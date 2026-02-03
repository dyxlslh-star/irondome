#!/usr/bin/env python3
"""
Iron Dome V6.8 - Main Entry Point
CRITICAL UPGRADE: Circuit Breaker Edition

CHANGES (V6.8):
- [NEW] Global Circuit Breaker - 全局熔断器保护
- [NEW] 6个风险检查器：每日亏损、持仓、连败、成交速度、API健康、全局回撤
- [NEW] Telegram控制：/breaker_status, /breaker_reset

PREVIOUS CHANGES (V6.7):
- GodsEye 2.0: Multi-venue price fusion (Coinbase + Binance + Bitstamp)
- Advanced Pricing: Fee Curve + Gamma Protection (15x) + Zone Strategy

PREVIOUS CHANGES (V6.6.2):
- [P0-1] Removed "Naked Maker" suicide logic (cancel_all_orders in main loop)
- [P0-2] Replaced place_quote_pair with synchronize_quotes (Diff Engine)

High-Frequency Market Making Bot for Polymarket Prediction Markets.
Implements Fee-Aware Maker + Adaptive Defense + Relayer Inventory Management.

CRITICAL: uvloop.install() must be called FIRST before any async operations.
"""
from __future__ import annotations
import asyncio
import signal
import sys
import time
from typing import Optional, Dict, Any

# === CRITICAL: Install uvloop FIRST ===
# This must happen before any other async imports
try:
    import uvloop
    uvloop.install()
    UVLOOP_ENABLED = True
except ImportError:
    UVLOOP_ENABLED = False
    print("WARNING: uvloop not available, using default event loop")

import structlog
import logging
import os
from pathlib import Path

# ═══════════════════════════════════════════════════════════════════════════
# Configure Logging with File Output
# ═══════════════════════════════════════════════════════════════════════════
# Create logs directory if it doesn't exist
log_dir = Path(__file__).parent.parent / "logs"
log_dir.mkdir(exist_ok=True)
log_file = log_dir / "iron_dome.log"

# Configure standard library logging (file output)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[
        # File handler - writes to logs/iron_dome.log
        logging.FileHandler(str(log_file), mode='a', encoding='utf-8'),
        # Stream handler - writes to console
        logging.StreamHandler(sys.stdout)
    ]
)

# Configure structured logging (structlog)
structlog.configure(
    processors=[
        structlog.stdlib.filter_by_level,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.stdlib.PositionalArgumentsFormatter(),
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.processors.UnicodeDecoder(),
        # Use ConsoleRenderer for both TTY and non-TTY (human-readable format)
        structlog.dev.ConsoleRenderer(),
    ],
    wrapper_class=structlog.stdlib.BoundLogger,
    context_class=dict,
    logger_factory=structlog.stdlib.LoggerFactory(),
    cache_logger_on_first_use=True,
)

logger = structlog.get_logger(__name__)

# Log startup information
logger.info(
    "logging_configured",
    log_file=str(log_file),
    log_level="INFO",
    output="file_and_console",
)

# Import modules after uvloop installation
from .config import get_settings, MarketMetadata, OperationMode
from .navigator import Navigator
from .market_data import MarketDataManager
from .guard import OracleGuard, GuardEvent
from .pricing import PricingEngine, VolatilityEstimator, _binary_call_price
from .pricing_v2 import PricingEngineV2  # [V6.7 Phase 2]
from .circuit_breaker import GlobalCircuitBreaker, BreakerConfig  # [V6.8]
from .tick_recorder import TickRecorder, create_tick_record  # [V7.0 Phase 3.1]
from .queue_tracker import QueuePositionTracker  # [V7.0 Phase 3.2A]
from .inventory_manager import InventoryManager, InventoryManagerConfig  # [V7.1 Phase 3.3]
from .hands import ExecutionEngine, OrderSide
from .shield import Shield, RiskEvent
from .courier import Courier, TelegramMessage, MessagePriority
from .metrics import get_metrics, AsyncLatencyTimer
from .trade_analytics import TradeAnalytics  # [V6.6.2++]


class IronDome:
    """
    Iron Dome V7.1 Phase 3.3 - The Main Bot (Full HFT System)
    Orchestrates all modules:
    - Module 0: Navigator (Market Discovery)
    - Module 1: GodsEye 2.0 (Multi-Source Market Data Fusion)
    - Module 1.5: Circuit Breaker (Global Risk Protection) [V6.8]
    - Module 1.7: Tick Recorder (Black Box) [V7.0 Phase 3.1]
    - Module 1.9: Queue Tracker (Position Monitoring) [V7.0 Phase 3.2A]
    - Module 1.8: Oracle Guard (APS)
    - Module 2: Brain V2 (Advanced Pricing Engine with Gamma Protection)
    - Module 3: Hands (Execution) [V6.6.2 UPGRADED]
    - Module 4: Shield (Risk)
    - Module 5: Courier (Notifications)
    - Module 6: Inventory Manager (Auto Inventory Management) [V7.1 Phase 3.3 NEW]
    """
    def __init__(self):
        self.settings = get_settings()
        self._running = False
        self._shutdown_event = asyncio.Event()
        self._start_time = time.time()
        
        # Current market
        self._current_market: Optional[MarketMetadata] = None
        
        # [V6.7] Pricing engine selection flag
        # Set to False to use V1 (safe fallback), True to use V2 (advanced pricing)
        self._use_pricing_v2 = True  # Default: use V2 for maximum performance
        
        # Initialize modules
        self._init_modules()
        
        # Main loop interval
        # ⭐ Optimized for 15-minute markets: 100ms → 20ms
        # Faster response to market changes with excellent network (0.9ms ping)
        self._tick_interval = 0.02  # 20ms (5x faster)
        self._tick_idle = self.settings.tick_idle_ms / 1000.0
        self._tick_active = self.settings.tick_active_ms / 1000.0
        self._tick_vol_threshold_pct = float(self.settings.tick_vol_threshold_pct)
        
        # P&L reporting interval
        self._pnl_report_interval = 300  # 5 minutes
        self._last_pnl_report = 0.0
        
        # Performance metrics
        self._metrics = get_metrics()
        self._perf_report_interval = 60  # 1 minute
        self._last_perf_report = 0.0
        
        # [V6.6.2++] Analytics reporting
        self._analytics_report_interval = 3600  # 1 hour
        self._last_analytics_report = 0.0
        self._book_stale_hits = 0
        
        # [V6.7] Quote comparison counter
        self._quote_counter = 0
        
        logger.info(
            "iron_dome_v67_initialized",
            version="6.7",
            edition="GodsEye_2.0_Advanced_Pricing",
            uvloop_enabled=UVLOOP_ENABLED,
            platform=sys.platform,
            pricing_engine="V2" if self._use_pricing_v2 else "V1",
        )
    
    def health_check(self) -> dict:
        """Return system health status."""
        return {
            "running": self._running,
            "current_market": self._current_market.market_id if self._current_market else None,
            "market_data_healthy": self._market_data.is_healthy() if hasattr(self, "_market_data") else False,
            "guard_mode": self._guard.state.operation_mode.name if hasattr(self, "_guard") else None,
            "should_quote": self._guard.state.should_quote if hasattr(self, "_guard") else False,
            "active_orders": len(self._execution.state.active_orders) if hasattr(self, "_execution") else 0,
            "yes_position": self._execution.state.yes_position if hasattr(self, "_execution") else 0.0,
            "no_position": self._execution.state.no_position if hasattr(self, "_execution") else 0.0,
        }
    
    def _init_modules(self) -> None:
        """Initialize all modules."""
        # Module 5: Courier (first for error reporting)
        self._courier = Courier()
        
        # Set up remote control callbacks
        self._courier.set_halt_callback(self._remote_halt)
        self._courier.set_resume_callback(self._remote_resume)
        self._courier.set_status_callback(self._get_system_status)
        self._courier.set_cancel_all_callback(self._remote_cancel_all)
        
        # [V6.7] Phase 2 pricing engine control callbacks
        try:
            self._courier.set_custom_callback('switch_v2', self._remote_switch_v2)
            self._courier.set_custom_callback('switch_v1', self._remote_switch_v1)
            self._courier.set_custom_callback('pricing_status', self._get_pricing_status)
            logger.info("v67_pricing_callbacks_registered")
        except AttributeError:
            # Fallback if courier doesn't support custom callbacks yet
            logger.warning("v67_pricing_callbacks_not_available", 
                          msg="Upgrade courier.py to enable /switch_v1, /switch_v2, /pricing_status commands")
        
        # [V6.8] Circuit Breaker control callbacks
        try:
            self._courier.set_custom_callback('breaker_status', self._get_breaker_status)
            self._courier.set_custom_callback('breaker_reset', self._remote_breaker_reset)
            logger.info("v68_breaker_callbacks_registered")
        except AttributeError:
            logger.warning("v68_breaker_callbacks_not_available")
        
        # [V7.0] Tick Recorder control callbacks
        try:
            self._courier.set_custom_callback('recorder_status', self._get_recorder_status)
            self._courier.set_custom_callback('recorder_toggle', self._remote_recorder_toggle)
            logger.info("v70_recorder_callbacks_registered")
        except AttributeError:
            logger.warning("v70_recorder_callbacks_not_available")
        
        # [V7.0 Phase 3.2A] Queue Tracker control callbacks
        try:
            self._courier.set_custom_callback('queue_status', self._get_queue_status)
            logger.info("v70_queue_callbacks_registered")
        except AttributeError:
            logger.warning("v70_queue_callbacks_not_available")
        
        # Module 0: Navigator
        self._navigator = Navigator(
            on_market_change=self._on_market_change,
            on_rotation_warning=self._on_rotation_warning,
        )
        
        # Module 1: Market Data
        self._market_data = MarketDataManager(
            on_latency_change=self._on_latency_change,
            on_heartbeat_stale=self._on_heartbeat_stale,
        )
        
        # Module 1.5: Circuit Breaker [V6.8]
        self._circuit_breaker = GlobalCircuitBreaker(
            config=BreakerConfig(
                max_daily_loss=self.settings.breaker_max_daily_loss,
                max_position_size=self.settings.breaker_max_position,
                losing_streak_threshold=self.settings.breaker_losing_streak,
                max_trades_per_minute=self.settings.breaker_max_trades_per_minute,
                api_error_rate_threshold=self.settings.breaker_api_error_rate,
                max_global_drawdown_percent=self.settings.breaker_max_drawdown_percent,
                cooldown_duration=self.settings.breaker_cooldown_duration,
            )
        )
        logger.info(
            "circuit_breaker_initialized", 
            version="6.8",
            max_daily_loss=self.settings.breaker_max_daily_loss,
            max_position=self.settings.breaker_max_position,
            losing_streak_threshold=self.settings.breaker_losing_streak
        )
        
        # Module 1.7: Tick Recorder [V7.0 Phase 3.1]
        self._tick_recorder = TickRecorder(
            data_dir=self.settings.tick_recorder_data_dir,
            batch_size=self.settings.tick_recorder_batch_size,
            flush_interval=self.settings.tick_recorder_flush_interval,
            compression_level=self.settings.tick_recorder_compression_level,
            enabled=self.settings.tick_recorder_enabled,
        )
        logger.info(
            "tick_recorder_initialized",
            version="7.0",
            enabled=self.settings.tick_recorder_enabled,
            data_dir=self.settings.tick_recorder_data_dir
        )
        
        # Module 1.9: Queue Position Tracker [V7.0 Phase 3.2A]
        self._queue_tracker = QueuePositionTracker(
            enabled=self.settings.queue_tracker_enabled,
            check_interval=self.settings.queue_tracker_check_interval,
        )
        logger.info(
            "queue_tracker_initialized",
            version="7.0_phase_3.2A",
            enabled=self.settings.queue_tracker_enabled,
            check_interval=self.settings.queue_tracker_check_interval
        )
        
        # Module 6: Inventory Manager [V7.1 Phase 3.3]
        # ✅ V7.1 FIX: enabled 只传给 InventoryManager，不传给 InventoryManagerConfig
        self._inventory_manager = InventoryManager(
            config=InventoryManagerConfig(
                # enabled 不传给 Config（Config 只包含配置参数）
                initial_inventory_usd=self.settings.inventory_initial_usd,
                min_inventory_per_side=self.settings.inventory_min_per_side,
                rebalance_threshold_percent=self.settings.inventory_rebalance_threshold_pct,
                check_interval_seconds=self.settings.inventory_check_interval,
                auto_refill_enabled=self.settings.inventory_auto_refill,
                auto_rebalance_enabled=self.settings.inventory_auto_rebalance,
                auto_redeem_enabled=self.settings.inventory_auto_redeem,
                gas_price_multiplier=self.settings.inventory_gas_multiplier,
            ),
            enabled=self.settings.inventory_manager_enabled,  # enabled 只传给 Manager
        )
        logger.info(
            "inventory_manager_initialized",
            version="7.1_phase_3.3",
            enabled=self.settings.inventory_manager_enabled,
            initial_inventory=self.settings.inventory_initial_usd,
            min_per_side=self.settings.inventory_min_per_side,
            rebalance_threshold=f"{self.settings.inventory_rebalance_threshold_pct}%",
        )
        
        # [V7.1] Inventory Manager control callbacks
        try:
            self._courier.set_custom_callback('inventory_status', self._get_inventory_status)
            logger.info("v71_inventory_callbacks_registered")
        except AttributeError:
            logger.warning("v71_inventory_callbacks_not_available")
        
        # Module 1.8: Guard
        self._guard = OracleGuard(
            on_guard_event=self._on_guard_event,
        )
        
        # Module 2: Pricing (V6.7 - Dual Engine Architecture)
        self._pricing_v1 = PricingEngine()  # V1 (legacy, safe fallback)
        self._pricing_v2 = PricingEngineV2()  # V2 (advanced with Gamma protection)
        self._volatility = VolatilityEstimator()
        self._pricing = self._pricing_v2 if self._use_pricing_v2 else self._pricing_v1
        
        logger.info(
            "pricing_engines_initialized",
            v1_enabled=True,
            v2_enabled=True,
            active_engine="V2" if self._use_pricing_v2 else "V1",
            mode="dual_engine_ready",
        )
        
        # [V6.6.2++] Trade Analytics Engine
        self._analytics = TradeAnalytics(
            bucket_size=10.0,  # 10ms buckets
            max_queue_size=10000,
            max_history=100000,
        )
        
        # Module 3: Execution (V6.6.2 UPGRADED)
        self._execution = ExecutionEngine(
            on_fill=self._on_fill,
            analytics=self._analytics,  # [V6.6.2++]
        )
        
        # Module 4: Shield (needs execution reference)
        self._shield = Shield(
            execution_engine=self._execution,
            on_risk_event=self._on_risk_event,
            on_exit_signal=self._on_exit_signal,
        )
        
        # ✅ FIX B1: Connect Shield's risk monitor to ExecutionEngine
        # This enables the 4 risk checks in synchronize_quotes():
        # - check_order_size(), check_position_concentration()
        # - check_liquidity(), check_slippage()
        self._execution.risk_monitor = self._shield._position_risk
        
        # ✅ FIX W1: Set total capital for concentration checks
        # Without this, check_position_concentration() will always skip
        initial_capital = self.settings.max_position_size * 2  # Conservative estimate
        self._shield._position_risk.set_total_capital(initial_capital)
        
        # ✅ FIX P0-1: Set starting value for PnL calculation
        # This enables accurate PnL tracking from the beginning
        self._shield.set_starting_value(initial_capital)
        
        logger.info(
            "risk_monitor_connected",
            total_capital=initial_capital,
            starting_value=initial_capital,
            max_position=self.settings.max_position_size,
        )
        
        # ═══════════════════════════════════════════════════════════════════
        # [V6.6.2.2 OPTIONAL] 启用 Telegram 按键控制面板
        # ═══════════════════════════════════════════════════════════════════
        # 功能: 在 Telegram 中使用按钮控制启动/停止/暂停机器人
        # 使用: 发送 /panel 打开控制面板
        # 禁用: 注释下面2行即可
        from .courier_enhanced_buttons import enhance_courier_with_buttons
        enhance_courier_with_buttons(self._courier, self)
        # ═══════════════════════════════════════════════════════════════════
    
    def _create_task(self, coro, task_name: str) -> None:
        """Create background task with error logging."""
        task = asyncio.create_task(coro)
        task.add_done_callback(lambda t: self._log_task_exception(t, task_name))
    
    def _log_task_exception(self, task: asyncio.Task, task_name: str) -> None:
        """Log exceptions from background tasks."""
        try:
            task.result()
        except asyncio.CancelledError:
            return
        except Exception as exc:
            logger.error("background_task_error", task=task_name, error=str(exc))
    
    async def start(self) -> None:
        """Start the Iron Dome."""
        logger.info("iron_dome_starting")
        started_modules = []  # Track which modules started successfully
        
        try:
            # Start modules in order
            await self._courier.start()
            started_modules.append('courier')
            
            await self._tick_recorder.start()  # [V7.0]
            started_modules.append('tick_recorder')
            
            await self._queue_tracker.start()  # [V7.0 Phase 3.2A]
            started_modules.append('queue_tracker')
            
            await self._navigator.start()
            started_modules.append('navigator')
            
            await self._market_data.start()
            started_modules.append('market_data')
            
            await self._analytics.start()  # [V6.6.2++]
            started_modules.append('analytics')
            
            await self._execution.start()
            started_modules.append('execution')
            
            await self._shield.start()
            started_modules.append('shield')
            
            await self._inventory_manager.start()  # [V7.1]
            started_modules.append('inventory_manager')
            
            self._running = True
            logger.info("iron_dome_v662_started")
            
            # Run main loop
            await self._main_loop()
            
        except KeyboardInterrupt:
            logger.info("keyboard_interrupt_during_startup")
            raise
        except (ConnectionError, OSError) as e:
            logger.error(
                "iron_dome_start_network_error",
                error=str(e)[:200],
                started_modules=started_modules,
                action="cleanup_and_exit"
            )
            await self._cleanup_started_modules(started_modules)
            await self._courier.send_error(str(e), "Startup - Network Error")
            raise
        except ValueError as e:
            logger.error(
                "iron_dome_start_config_error",
                error=str(e),
                started_modules=started_modules,
                action="cleanup_and_exit"
            )
            await self._cleanup_started_modules(started_modules)
            await self._courier.send_error(str(e), "Startup - Configuration Error")
            raise
        except Exception as e:
            logger.error(
                "iron_dome_start_error",
                error=str(e),
                error_type=type(e).__name__,
                started_modules=started_modules,
                action="cleanup_and_exit",
                exc_info=True
            )
            await self._cleanup_started_modules(started_modules)
            await self._courier.send_error(str(e), "Startup")
            raise
    
    async def _cleanup_started_modules(self, started_modules: list) -> None:
        """Cleanup resources for modules that started successfully."""
        logger.info("cleaning_up_started_modules", modules=started_modules)
        
        # Stop in reverse order
        if 'inventory_manager' in started_modules:
            try:
                await self._inventory_manager.stop()
            except Exception as e:
                logger.warning("inventory_manager_cleanup_error", error=str(e)[:100])
        
        if 'shield' in started_modules:
            try:
                await self._shield.stop()
            except Exception as e:
                logger.warning("shield_cleanup_error", error=str(e)[:100])
        
        if 'execution' in started_modules:
            try:
                await self._execution.stop()
            except Exception as e:
                logger.warning("execution_cleanup_error", error=str(e)[:100])
        
        if 'analytics' in started_modules:
            try:
                await self._analytics.stop()
            except Exception as e:
                logger.warning("analytics_cleanup_error", error=str(e)[:100])
        
        if 'market_data' in started_modules:
            try:
                await self._market_data.stop()
            except Exception as e:
                logger.warning("market_data_cleanup_error", error=str(e)[:100])
        
        if 'navigator' in started_modules:
            try:
                await self._navigator.stop()
            except Exception as e:
                logger.warning("navigator_cleanup_error", error=str(e)[:100])
        
        if 'queue_tracker' in started_modules:
            try:
                await self._queue_tracker.stop()
            except Exception as e:
                logger.warning("queue_tracker_cleanup_error", error=str(e)[:100])
        
        if 'tick_recorder' in started_modules:
            try:
                await self._tick_recorder.stop()
            except Exception as e:
                logger.warning("tick_recorder_cleanup_error", error=str(e)[:100])
        
        # Don't stop courier - we might still need it for error messages
        
        logger.info("cleanup_complete")
    
    async def stop(self) -> None:
        """Stop the Iron Dome."""
        logger.info("iron_dome_stopping")
        self._running = False
        self._shutdown_event.set()
        
        # Stop modules in reverse order
        await self._inventory_manager.stop()  # [V7.1]
        await self._shield.stop()
        await self._execution.stop()
        await self._analytics.stop()  # [V6.6.2++]
        await self._market_data.stop()
        await self._navigator.stop()
        await self._queue_tracker.stop()  # [V7.0 Phase 3.2A]
        await self._tick_recorder.stop()  # [V7.0] Stop before courier (flush data)
        await self._courier.stop()
        
        logger.info("iron_dome_stopped")
    
    async def _main_loop(self) -> None:
        """Main trading loop."""
        logger.info("main_loop_started")
        
        while self._running:
            try:
                loop_start = time.time()
                
                # 1. Update guard with latest data
                guard_state = await self._update_guard()
                
                # [V6.6.2++] Update execution engine with current latency
                latency = self._market_data.get_latency("deribit")
                self._execution.update_latency(latency)
                
                # 2. Check if we should trade
                if not guard_state.should_quote:
                    # Cancel existing orders if guard triggered
                    if self._execution.state.active_orders:
                        await self._execution.cancel_all_orders()
                    await asyncio.sleep(self._tick_interval)
                    continue
                
                # 3. Update risk monitoring
                if self._current_market:
                    # ✅ FIX H2: Now uses async _calculate_portfolio_value with USDC balance
                    portfolio_value = await self._calculate_portfolio_value()
                    self._shield.update(
                        market=self._current_market,
                        yes_probability=self._pricing.state.yes_fair_price,
                        portfolio_value=portfolio_value,
                    )
                    
                    # Check if exit signal
                    if self._shield.state.should_exit:
                        await self._handle_exit()
                        continue
                
                # 4. Generate and place quotes (V6.6.2 CRITICAL CHANGE)
                # ✅ V7.2: Add Vampire spread multiplier (replaces ASK-Only mode)
                vampire_spread = self._guard._vampire.get_spread_multiplier()
                combined_spread = guard_state.spread_multiplier * self._shield.state.spread_multiplier * vampire_spread
                
                # Log when Vampire protection is active
                if vampire_spread > 1.0:
                    logger.info(
                        "vampire_protection_active",
                        vampire_multiplier=f"{vampire_spread}x",
                        combined_multiplier=f"{combined_spread:.2f}x",
                        strategy="dual_sided_wide_spreads"
                    )
                
                await self._quote_loop(combined_spread)
                
                # 5. Update order states (now handled by reconciliation watchdog)
                await self._execution.update_orders()
                
                # 6. Periodic P&L reporting
                await self._maybe_report_pnl()
                
                # 7. Periodic performance reporting
                self._maybe_report_performance()
                
                # 8. [V6.6.2++] Periodic analytics reporting
                await self._maybe_report_analytics()
                
                # 9. [V7.1] Periodic inventory check and rebalance
                await self._inventory_manager.check_and_rebalance()
                
                # 10. Sleep for tick interval (dynamic)
                change_pct = self._market_data.get_price_change_pct(1.0)
                self._tick_interval = self._tick_active if change_pct >= self._tick_vol_threshold_pct else self._tick_idle
                elapsed = time.time() - loop_start
                sleep_time = max(0, self._tick_interval - elapsed)
                await asyncio.sleep(sleep_time)
                
            except asyncio.CancelledError:
                break
            except (ConnectionError, OSError) as e:
                logger.warning(
                    "main_loop_network_error",
                    error=str(e)[:200],
                    action="retry_next_cycle"
                )
                await self._courier.send_error(str(e)[:200], "Main Loop - Network Error")
                await asyncio.sleep(5)
            except ValueError as e:
                logger.error(
                    "main_loop_validation_error",
                    error=str(e),
                    action="skip_and_continue"
                )
                await self._courier.send_error(str(e), "Main Loop - Validation Error")
                await asyncio.sleep(1)
            except Exception as e:
                logger.error(
                    "main_loop_error",
                    error=str(e),
                    error_type=type(e).__name__,
                    exc_info=True
                )
                await self._courier.send_error(str(e), "Main Loop")
                await asyncio.sleep(1)
    
    async def _update_guard(self):
        """Update guard with latest market data."""
        # Get market data metrics
        velocity = self._market_data.get_price_velocity()
        latency = self._market_data.get_latency("deribit")
        
        # Get current quotes for vampire check from Polymarket orderbook
        yes_bid, no_bid = await self._get_polymarket_bids()
        if yes_bid == 0.0 and no_bid == 0.0:
            self._book_stale_hits += 1
            # ✅ V7.1 FIX: Increased threshold from 3 to 10 hits
            # WebSocket updates are fast (54 events/sec), but cache may be stale during market inactivity
            # 10 consecutive hits = ~200ms of missing data, indicating real WebSocket issues
            if self._book_stale_hits >= 10:
                if not self._guard._manual_halt:
                    # First time detecting stale cache - halt and notify
                    self._guard.halt("Polymarket orderbook cache stale")
                # else: Already halted, guard.halt() will handle deduplication
        else:
            self._book_stale_hits = 0
            # ✅ FIX V4: If cache becomes healthy again, auto-resume
            if self._guard._manual_halt and self._guard.state.halt_reason == "Polymarket orderbook cache stale":
                self._guard.resume()
                logger.info("oracle_guard_auto_resumed", reason="orderbook cache healthy")
        
        return self._guard.update(
            price_velocity=velocity,
            yes_bid=yes_bid,
            no_bid=no_bid,
            latency_ms=latency,
        )
    
    async def _get_polymarket_bids(self) -> tuple[float, float]:
        """
        Get best bid prices for YES and NO tokens from Polymarket orderbook.
        Used by Vampire Guard to detect:
        Bid(YES) + Bid(NO) > (1.0 - Fee) condition
        
        Returns:
            Tuple of (yes_bid, no_bid) prices (0-1 scale)
        """
        if not self._current_market:
            return (0.0, 0.0)
        
        yes_token_id, no_token_id = self._current_market.token_ids
        yes_bid = self._execution.get_best_bid(yes_token_id)
        no_bid = self._execution.get_best_bid(no_token_id)
        
        # ✅ FIX: Handle None (no data or stale data)
        if yes_bid is None:
            yes_bid = 0.0
        if no_bid is None:
            no_bid = 0.0
        
        return (yes_bid, no_bid)
    
    async def _quote_loop(self, spread_multiplier: float) -> None:
        """
        Generate and place quotes.
        
        [V6.6.2 CRITICAL CHANGE]:
        - REMOVED: cancel_all_orders() - "Naked Maker" suicide logic
        - ADDED: synchronize_quotes() - Diff Engine (only send changes)
        
        [V6.7 UPGRADE]:
        - Dual engine architecture: V1 (legacy) + V2 (advanced)
        - V2 features: Fee Curve Rebate + Gamma Protection + Zone Strategy
        - Remote switchable via Telegram: /switch_v1 or /switch_v2
        
        [V6.8 UPGRADE]:
        - Circuit Breaker protection: Check before generating quotes
        """
        if not self._current_market:
            return

        # ✅ Enhanced market metadata validation
        if len(self._current_market.token_ids) < 2:
            logger.error(
                "invalid_market_token_ids_count",
                market_id=self._current_market.market_id,
                token_ids=self._current_market.token_ids,
                expected=2,
                actual=len(self._current_market.token_ids),
            )
            return
        
        # ✅ Validate token_id format (must be valid hexadecimal)
        for idx, token_id in enumerate(self._current_market.token_ids):
            if not token_id:
                logger.error(
                    "empty_token_id",
                    market_id=self._current_market.market_id,
                    index=idx,
                )
                return
            
            # Remove 0x prefix if present
            hex_part = token_id[2:] if token_id.startswith('0x') else token_id
            
            # Check if valid hexadecimal
            try:
                int(hex_part, 16)
            except ValueError:
                logger.error(
                    "invalid_token_id_format",
                    market_id=self._current_market.market_id,
                    token_id=token_id[:20],
                    index=idx,
                    reason="not_valid_hexadecimal",
                )
                return
            
            # Check minimum length (should be substantial, e.g., 64 chars)
            if len(hex_part) < 10:
                logger.error(
                    "token_id_too_short",
                    market_id=self._current_market.market_id,
                    token_id=token_id,
                    index=idx,
                    length=len(hex_part),
                )
                return
        
        # ═══════════════════════════════════════════════════════════════
        # [V6.8] Circuit Breaker Pre-Trade Check
        # ═══════════════════════════════════════════════════════════════
        # ✅ V7.2 FIX P0-1: Use actual PnL from Shield (includes USDC + positions)
        yes_pos, no_pos = self._execution.get_position()
        total_position = abs(yes_pos) + abs(no_pos)
        current_pnl = self._shield.get_pnl()  # Real PnL calculation
        
        if not self._circuit_breaker.check_before_trade(current_pnl, total_position):
            logger.warning(
                "quote_generation_halted_by_breaker",
                pnl=f"{current_pnl:+.2f}",
                position=f"{total_position:.2f}",
                breaker_state=self._circuit_breaker.state.name,
                action="SKIP_QUOTE"
            )
            if self._execution.state.active_orders:
                await self._execution.cancel_all_orders()
            return  # Skip this quote cycle
        
        # Update position tracking
        self._circuit_breaker.update_position(total_position)
        
        # Update pricing state
        ref_price = self._market_data.get_reference_price()
        if not ref_price:
            return
        
        # ✅ V7.2: Handle "Up or Down" markets
        # These markets use the opening price (start of period) as strike
        # For simplicity, we use current price as strike (approximation)
        strike_price = self._current_market.strike_price
        
        if strike_price is None:
            if self._current_market.is_up_or_down:
                # "Up or Down" market: use current price as strike
                strike_price = ref_price
                logger.info(
                    "up_or_down_using_current_as_strike",
                    market_id=self._current_market.market_id[:10],
                    question=self._current_market.question[:60],
                    strike=f"${strike_price:.2f}",
                    note="using_current_price_as_opening_price"
                )
            else:
                # Regular market without strike - skip
                logger.warning(
                    "missing_strike_price",
                    market_id=self._current_market.market_id,
                    question=self._current_market.question[:80],
                )
                if self._execution.state.active_orders:
                    await self._execution.cancel_all_orders()
                return
        
        vol = self._volatility.update(ref_price)
        
        # Black-Scholes binary probability (call = above)
        time_left_years = self._current_market.time_to_expiry() / 31536000.0
        raw_prob = _binary_call_price(ref_price, strike_price, time_left_years, 0.0, vol)
        yes_prob = raw_prob if self._current_market.is_above_market else 1.0 - raw_prob
        
        # Update inventory
        yes_pos, no_pos = self._execution.get_position()
        
        # ═══════════════════════════════════════════════════════════════════════
        # [V6.7] Update V2 engine with BTC parameters (Phase 2)
        # ═══════════════════════════════════════════════════════════════════════
        self._pricing_v2.update_btc_params(ref_price, strike_price)
        self._pricing_v2.update_market_state(
            yes_price=yes_prob,
            no_price=1.0 - yes_prob,
            time_to_expiry=self._current_market.time_to_expiry(),
            yes_inventory=yes_pos,
            no_inventory=no_pos,
        )
        
        # ═══════════════════════════════════════════════════════════════════════
        # [V6.7] Update V1 engine (legacy)
        # ═══════════════════════════════════════════════════════════════════════
        self._pricing_v1.update_volatility(ref_price)
        self._pricing_v1.update_market_state(
            yes_prob=yes_prob,
            volatility=vol,
            time_to_expiry=self._current_market.time_to_expiry(),
            yes_inventory=yes_pos,
            no_inventory=no_pos,
        )
        
        # ═══════════════════════════════════════════════════════════════════════
        # [V6.7] Generate quotes from both engines for comparison
        # ═══════════════════════════════════════════════════════════════════════
        quote_pair_v1 = self._pricing_v1.generate_quote_pair(
            yes_token_id=self._current_market.token_ids[0],
            no_token_id=self._current_market.token_ids[1],
            size=100.0,
            spread_multiplier=spread_multiplier,
        )
        
        # V2 generates individual quotes (YES + NO)
        quote_v2_yes = self._pricing_v2.generate_quote_v2(
            token_id=self._current_market.token_ids[0],
            side="YES",
            size=100.0,
            spread_multiplier=spread_multiplier,
        )
        
        quote_v2_no = self._pricing_v2.generate_quote_v2(
            token_id=self._current_market.token_ids[1],
            side="NO",
            size=100.0,
            spread_multiplier=spread_multiplier,
        )
        
        # ═══════════════════════════════════════════════════════════════════════
        # [V6.7] Log V1 vs V2 comparison (every 10 quotes)
        # ═══════════════════════════════════════════════════════════════════════
        self._quote_counter += 1
        if self._quote_counter % 10 == 0:
            logger.info(
                "pricing_v1_v2_comparison",
                # V1 data
                v1_yes_bid=f"{quote_pair_v1.yes_quote.bid_price:.4f}",
                v1_yes_ask=f"{quote_pair_v1.yes_quote.ask_price:.4f}",
                v1_yes_spread_bps=int(quote_pair_v1.yes_quote.spread * 10000),
                # V2 data
                v2_yes_bid=f"{quote_v2_yes.bid_price:.4f}",
                v2_yes_ask=f"{quote_v2_yes.ask_price:.4f}",
                v2_yes_spread_bps=quote_v2_yes.spread_bps,
                v2_rebate_bps=int(quote_v2_yes.rebate * 10000),
                v2_net_edge_bps=quote_v2_yes.net_edge_bps,
                v2_zone=quote_v2_yes.zone,
                v2_gamma_factor=f"{quote_v2_yes.gamma_factor:.1f}x",
                # Differences
                bid_diff_bps=int((quote_v2_yes.bid_price - quote_pair_v1.yes_quote.bid_price) * 10000),
                ask_diff_bps=int((quote_v2_yes.ask_price - quote_pair_v1.yes_quote.ask_price) * 10000),
                active_engine="V2" if self._use_pricing_v2 else "V1",
            )
        
        # ═══════════════════════════════════════════════════════════════════════
        # [V6.7] Choose which engine to use (switchable via Telegram)
        # ═══════════════════════════════════════════════════════════════════════
        if self._use_pricing_v2:
            # Use V2 (convert QuoteV2 to QuotePair for execution engine)
            from .pricing import Quote, QuotePair
            
            quote_pair_v2 = QuotePair(
                yes_quote=Quote(
                    token_id=quote_v2_yes.token_id,
                    side=quote_v2_yes.side,
                    bid_price=quote_v2_yes.bid_price,
                    ask_price=quote_v2_yes.ask_price,
                    bid_size=quote_v2_yes.bid_size,
                    ask_size=quote_v2_yes.ask_size,
                    fair_price=quote_v2_yes.fair_price,
                    spread=quote_v2_yes.spread,
                    timestamp=quote_v2_yes.timestamp,
                ),
                no_quote=Quote(
                    token_id=quote_v2_no.token_id,
                    side=quote_v2_no.side,
                    bid_price=quote_v2_no.bid_price,
                    ask_price=quote_v2_no.ask_price,
                    bid_size=quote_v2_no.bid_size,
                    ask_size=quote_v2_no.ask_size,
                    fair_price=quote_v2_no.fair_price,
                    spread=quote_v2_no.spread,
                    timestamp=quote_v2_no.timestamp,
                ),
                timestamp=quote_v2_yes.timestamp,
            )
            
            # ✅ V7.2: Set market conditions for dynamic slippage
            # Gamma Zone: gamma_factor > 2.0 means near expiry with high risk
            in_gamma_zone = quote_v2_yes.gamma_factor > 2.0
            self._execution.set_market_conditions(
                in_gamma_zone=in_gamma_zone,
                market_liquidity=self._current_market.liquidity
            )
            
            # ✅ V7.2: Removed ASK-Only conversion
            # Now using Vampire spread multiplier for dual-sided protection
            await self._execution.synchronize_quotes(quote_pair_v2)
        else:
            # Use V1 (legacy)
            # ✅ V7.2: Set market conditions for dynamic slippage (V1 doesn't have gamma_factor)
            # For V1, check time_to_expiry directly (< 300 seconds = 5 min = Gamma Zone)
            tte = self._current_market.time_to_expiry()
            in_gamma_zone = tte < 300  # Less than 5 minutes to expiry
            self._execution.set_market_conditions(
                in_gamma_zone=in_gamma_zone,
                market_liquidity=self._current_market.liquidity
            )
            
            # ✅ V7.2: Removed ASK-Only conversion, always use dual-sided quotes
            await self._execution.synchronize_quotes(quote_pair_v1)
        
        # ═══════════════════════════════════════════════════════════════════════
        # [V7.0] Record this tick (Black Box)
        # ═══════════════════════════════════════════════════════════════════════
        self._record_tick(
            ref_price=ref_price,
            strike_price=strike_price,
            vol=vol,
            yes_prob=yes_prob,
            time_to_expiry=self._current_market.time_to_expiry(),
            quote_pair=quote_pair_v2 if self._use_pricing_v2 else quote_pair_v1,
            quote_v2=quote_v2_yes if self._use_pricing_v2 else None,
        )
        
        # ═══════════════════════════════════════════════════════════════════════
        # [V7.0 Phase 3.2A] Queue Position Tracking
        # ═══════════════════════════════════════════════════════════════════════
        await self._check_queue_positions(
            quote_pair=quote_pair_v2 if self._use_pricing_v2 else quote_pair_v1,
            time_to_expiry=self._current_market.time_to_expiry(),
            pricing_zone=quote_v2_yes.zone if self._use_pricing_v2 and quote_v2_yes else "UNKNOWN",
        )
    
    def _record_tick(
        self,
        ref_price: float,
        strike_price: float,
        vol: float,
        yes_prob: float,
        time_to_expiry: int,
        quote_pair,
        quote_v2=None,
    ) -> None:
        """
        [V7.0] Record a tick to the black box
        
        Called after every quote generation to capture:
        - Input: Market data (prices, orderbook)
        - Processing: Pricing engine calculations
        - Output: Our quotes
        - Result: Fill events (if any)
        """
        # Get market data
        basis_stats = self._market_data.get_basis_stats() if hasattr(self._market_data, "get_basis_stats") else {}
        basis = basis_stats.get("basis_current", 0.0) if basis_stats else 0.0
        
        # Get orderbook (best bid/ask)
        yes_token_id = self._current_market.token_ids[0]
        no_token_id = self._current_market.token_ids[1]
        best_yes_bid = self._execution.get_best_bid(yes_token_id)
        best_yes_ask = self._execution.get_best_ask(yes_token_id)
        best_no_bid = self._execution.get_best_bid(no_token_id)
        best_no_ask = self._execution.get_best_ask(no_token_id)
        
        # ✅ FIX: Handle None (no data or stale data) - use 0.0 as fallback
        if best_yes_bid is None:
            best_yes_bid = 0.0
        if best_yes_ask is None:
            best_yes_ask = 0.0
        if best_no_bid is None:
            best_no_bid = 0.0
        if best_no_ask is None:
            best_no_ask = 0.0
        
        # Get position
        yes_pos, no_pos = self._execution.get_position()
        
        # Get V2 metrics (if using V2)
        gamma_factor = quote_v2.gamma_factor if quote_v2 else 1.0
        pricing_zone = quote_v2.zone if quote_v2 else "N/A"
        rebate_bps = int(quote_v2.rebate * 10000) if quote_v2 else 0
        
        # Create tick record
        tick = create_tick_record(
            timestamp=time.time(),
            # Market data
            binance_price=self._market_data.get_price("binance") or 0.0,
            coinbase_price=self._market_data.get_price("coinbase") or 0.0,
            fused_price=ref_price,
            basis=basis,
            # Orderbook
            best_yes_bid=best_yes_bid,
            best_yes_ask=best_yes_ask,
            best_no_bid=best_no_bid,
            best_no_ask=best_no_ask,
            # My quotes
            my_yes_bid=quote_pair.yes_quote.bid_price,
            my_yes_ask=quote_pair.yes_quote.ask_price,
            my_no_bid=quote_pair.no_quote.bid_price,
            my_no_ask=quote_pair.no_quote.ask_price,
            my_spread_bps=int(quote_pair.yes_quote.spread * 10000),
            # Pricing engine
            pricing_engine="V2" if self._use_pricing_v2 else "V1",
            yes_prob=yes_prob,
            volatility=vol,
            time_to_expiry=time_to_expiry,
            gamma_factor=gamma_factor,
            pricing_zone=pricing_zone,
            rebate_bps=rebate_bps,
            # Position
            yes_position=yes_pos,
            no_position=no_pos,
            # Risk
            guard_mode=self._guard.state.operation_mode.name,
            circuit_breaker_state=self._circuit_breaker.state.name,
            # Performance
            latency_ms=self._market_data.get_latency("coinbase"),  # Use Coinbase latency (anchor source)
        )
        
        # Record (non-blocking)
        self._tick_recorder.record(tick)
    
    async def _check_queue_positions(
        self,
        quote_pair,
        time_to_expiry: int,
        pricing_zone: str,
    ) -> None:
        """
        [V7.0 Phase 3.2A] Check queue positions for active orders.
        
        Monitors our position in the order queue to understand:
        - How many orders are ahead of us
        - Our estimated queue position
        - Whether we are likely to get filled
        
        This data is crucial for Phase 3.2B (smart queue jumping).
        """
        if not self._queue_tracker.enabled:
            return
        
        if not self._current_market:
            return
        
        try:
            # Throttle checks to configured interval
            if not self._queue_tracker.should_check():
                return

            # Get active orders
            active_orders = self._execution.state.active_orders
            if not active_orders:
                return
            
            # Get orderbook for queue analysis
            yes_token_id = self._current_market.token_ids[0]
            no_token_id = self._current_market.token_ids[1]
            
            # Get orderbook data (L2 snapshot)
            yes_book = await self._execution.get_orderbook(yes_token_id)
            no_book = await self._execution.get_orderbook(no_token_id)
            
            # Check each active order's queue position
            for order_id, order_info in active_orders.items():
                # Determine which orderbook to use
                token_id = order_info.token_id
                if token_id == yes_token_id:
                    order_book = yes_book
                elif token_id == no_token_id:
                    order_book = no_book
                else:
                    continue
                
                if not order_book:
                    continue
                
                # Estimate queue position
                side = "BUY" if order_info.side == OrderSide.BUY else "SELL"
                snapshot = self._queue_tracker.estimate_queue_position(
                    order_id=order_id,
                    my_order={
                        'price': order_info.price,
                        'size': order_info.remaining_size,
                        'side': side,
                    },
                    order_book=order_book,
                    time_to_expiry=time_to_expiry,
                    pricing_zone=pricing_zone,
                )
                
                # Log warning if position is poor (Phase 3.2A: monitoring only)
                if snapshot and snapshot.position_category.value in ['POOR', 'CRITICAL']:
                    logger.warning(
                        "queue_position_poor",
                        order_id=order_id[:8],
                        price=snapshot.price,
                        position=snapshot.position_estimate,
                        ahead_size=f"{snapshot.ahead_size_estimate:.0f}",
                        category=snapshot.position_category.value,
                        action="MONITOR_ONLY",  # Phase 3.2A: no action
                    )
                    
        except ValueError as e:
            # Data validation error - log and continue
            logger.debug(
                "queue_position_validation_error",
                error=str(e),
                action="skip_this_check"
            )
        except Exception as e:
            # Don't let queue tracking errors affect main loop
            logger.debug(
                "queue_position_check_error",
                error=str(e),
                error_type=type(e).__name__
            )
    
    async def _handle_exit(self) -> None:
        """Handle exit signal from shield."""
        logger.warning(
            "exit_signal_received",
            reason=self._shield.state.exit_reason,
        )
        
        # Cancel all orders
        await self._execution.cancel_all_orders()
        
        # Add market for redemption monitoring
        if self._current_market:
            yes_pos, no_pos = self._execution.get_position()
            if yes_pos > 0 or no_pos > 0:
                self._shield.add_market_for_redemption(
                    self._current_market,
                    max(yes_pos, no_pos),
                )
        
        # Halt guard
        self._guard.halt(self._shield.state.exit_reason or "Risk exit")
    
    async def _calculate_portfolio_value(self) -> float:
        """
        Calculate current portfolio value.
        
        ✅ FIX H2: Now includes USDC balance for complete PnL calculation
        
        Portfolio Value = USDC Balance + Position Market Value
        Position Market Value = YES_pos * YES_price + NO_pos * NO_price
        """
        yes_pos, no_pos = self._execution.get_position()
        yes_price = self._pricing.state.yes_fair_price
        no_price = self._pricing.state.no_fair_price
        
        # Calculate position market value
        position_value = yes_pos * yes_price + no_pos * no_price
        
        # ✅ FIX H2: Get USDC balance for complete portfolio value
        usdc_balance = 0.0
        try:
            balance = await self._execution.get_collateral_balance()
            if balance is not None:
                usdc_balance = balance
        except Exception as e:
            # If we can't get USDC balance, log and continue with position value only
            logger.debug(
                "usdc_balance_fetch_failed",
                error=str(e)[:100],
                fallback="position_value_only"
            )
        
        total_value = usdc_balance + position_value
        return total_value
    
    async def _maybe_report_pnl(self) -> None:
        """Report P&L periodically."""
        now = time.time()
        if now - self._last_pnl_report < self._pnl_report_interval:
            return
        
        self._last_pnl_report = now
        pnl = self._shield.get_pnl()
        drawdown = self._shield.get_drawdown()
        yes_pos, no_pos = self._execution.get_position()
        
        await self._courier.send_pnl_update(
            pnl=pnl,
            drawdown=drawdown,
            yes_position=yes_pos,
            no_position=no_pos,
        )
    
    def _maybe_report_performance(self) -> None:
        """Report performance metrics periodically."""
        now = time.time()
        if now - self._last_perf_report < self._perf_report_interval:
            return
        
        self._last_perf_report = now
        
        # Print performance report to console
        self._metrics.print_report()
        
        # Log summary
        stats = self._metrics.get_all_stats()
        order_stats = stats["latencies"].get("order_total", {})
        if order_stats.get("count", 0) > 0:
            logger.info(
                "performance_summary",
                order_avg_ms=f"{order_stats['avg']:.1f}",
                order_p95_ms=f"{order_stats.get('p95', 0):.1f}",
                orders_placed=stats["counters"]["orders_placed"],
                orders_failed=stats["counters"]["orders_failed"],
            )
    
    async def _maybe_report_analytics(self) -> None:
        """
        [V6.6.2++] Report trade analytics periodically.
        
        Provides insights into latency-performance relationship.
        """
        now = time.time()
        if now - self._last_analytics_report < self._analytics_report_interval:
            return
        
        self._last_analytics_report = now
        
        try:
            # Get analytics summary
            summary = self._analytics.get_summary()
            
            if summary.get("total_trades", 0) < 10:
                # Not enough data yet
                return
            
            # Log summary
            logger.info(
                "analytics_summary",
                total_trades=summary["total_trades"],
                total_pnl=f"${summary['total_pnl']:+,.2f}",
                avg_pnl=f"${summary['avg_pnl']:+,.4f}",
                win_rate=f"{summary['win_rate']*100:.1f}%",
                adverse_rate=f"{summary['adverse_rate']*100:.1f}%",
                avg_deribit_latency=f"{summary['avg_deribit_latency']:.1f}ms",
                avg_api_latency=f"{summary['avg_api_latency']:.1f}ms",
            )
            
            # Get latency performance breakdown
            performance = self._analytics.get_latency_performance()
            
            if performance:
                logger.info(
                    "latency_performance_breakdown",
                    buckets=len(performance),
                    data=performance,
                )
            
            # Get threshold suggestions
            thresholds = self._analytics.suggest_thresholds()
            
            logger.info(
                "suggested_thresholds",
                defensive=f"{thresholds['defensive_threshold']:.0f}ms",
                stop=f"{thresholds['stop_threshold']:.0f}ms",
                confidence=thresholds['confidence'],
                reason=thresholds['reason'],
            )
            
            # Send detailed report to Telegram (optional, only if significant data)
            if summary["total_trades"] >= 100:
                report = self._analytics.generate_report()
                # Split report into chunks if too long
                max_length = 4000  # Telegram message limit
                if len(report) > max_length:
                    chunks = [report[i:i+max_length] for i in range(0, len(report), max_length)]
                    for i, chunk in enumerate(chunks):
                        await self._courier.send(TelegramMessage(
                            text=f"📊 分析报告 ({i+1}/{len(chunks)})\n\n{chunk}",
                            priority=MessagePriority.NORMAL,
                        ))
                else:
                    await self._courier.send(TelegramMessage(
                        text=f"📊 交易分析报告\n\n{report}",
                        priority=MessagePriority.NORMAL,
                    ))
        
        except (ConnectionError, OSError) as e:
            logger.warning(
                "analytics_report_network_error",
                error=str(e)[:100],
                action="skip_this_report"
            )
        except Exception as e:
            logger.error(
                "analytics_report_error",
                error=str(e),
                error_type=type(e).__name__
            )
    
    # =========================================================================
    # Callbacks
    # =========================================================================
    
    def _on_market_change(self, market: MarketMetadata) -> None:
        """
        Handle market change from Navigator.
        
        ✅ FIX P0-17: Notify all modules about market change
        """
        self._current_market = market
        
        # Notify execution engine
        self._execution.set_market(market)
        
        # ✅ FIX P0-17: Notify market data manager (for price correlation)
        self._market_data.set_market(market)
        
        # ✅ FIX: Reset pricing state with correct parameters based on engine type
        if self._use_pricing_v2:
            # V2 needs yes_price and no_price (not yes_prob)
            self._pricing.update_market_state(
                yes_price=0.5,  # Start at 50% probability
                no_price=0.5,
                time_to_expiry=market.time_to_expiry(),
                yes_inventory=0.0,
                no_inventory=0.0,
            )
        else:
            # V1 uses yes_prob
            self._pricing.update_market_state(
                yes_prob=0.5,
                time_to_expiry=market.time_to_expiry(),
            )
        
        logger.info(
            "market_changed",
            market_id=market.market_id,
            neg_risk=market.neg_risk,
        )
        
        # [V7.1] Notify inventory manager and ensure inventory
        self._inventory_manager.set_market(market)
        self._create_task(
            self._ensure_market_inventory(market),
            "ensure_market_inventory"
        )
        
        # Notify via courier (async, fire and forget)
        self._create_task(self._courier.send_market_change(
            market.market_id,
            market.question,
            market.neg_risk,
        ), "send_market_change")
    
    def _on_rotation_warning(self, next_market: MarketMetadata, seconds: int) -> None:
        """Handle rotation warning from Navigator."""
        logger.warning(
            "rotation_warning",
            next_market=next_market.market_id,
            seconds=seconds,
        )
    
    def _on_latency_change(self, source: str, latency_ms: float) -> None:
        """Handle latency change from Market Data."""
        # Guard handles latency through update cycle
        pass
    
    def _on_guard_event(self, event: GuardEvent) -> None:
        """Handle guard event."""
        self._create_task(self._courier.send_guard_event(event), "send_guard_event")
    
    def _remote_halt(self) -> None:
        """Handle remote halt command from Telegram."""
        logger.warning("remote_halt_triggered")
        self._guard.halt("Telegram 远程停止指令")
    
    def _remote_resume(self) -> None:
        """Handle remote resume command from Telegram."""
        logger.info("remote_resume_triggered")
        # 🔧 修复：Guard.resume() 不会自动恢复 should_quote
        self._guard.resume()
        self._guard.state.should_quote = True
    
    def _get_system_status(self) -> dict:
        """Get current system status for Telegram commands."""
        # [V6.6.2++] Include analytics data
        analytics_data = None
        try:
            summary = self._analytics.get_summary()
            if summary.get('total_trades', 0) >= 10:
                analytics_data = {
                    'summary': summary,
                    'performance': self._analytics.get_latency_performance(),
                    'thresholds': self._analytics.suggest_thresholds(),
                }
        except Exception as e:
            logger.debug(
                "analytics_status_error",
                error=str(e),
                error_type=type(e).__name__
            )
        
        return {
            'uptime': time.time() - self._start_time,
            'guard_state': self._guard.state.operation_mode.name,
            'market_id': self._current_market.market_id if self._current_market else None,
            'market_name': self._current_market.question if self._current_market else None,
            'neg_risk': self._current_market.neg_risk if self._current_market else False,
            'yes_price': self._pricing.state.yes_fair_price,
            'no_price': self._pricing.state.no_fair_price,
            'yes_position': self._execution.state.yes_position,
            'no_position': self._execution.state.no_position,
            'pnl': self._shield.get_pnl(),
            'drawdown': self._shield.get_drawdown(),
            'max_position_size': self.settings.max_position_size,
            'max_drawdown_percent': self.settings.max_drawdown_percent,
            'orders_placed': self._metrics._counters.get('orders_placed', 0),
            'orders_failed': self._metrics._counters.get('orders_failed', 0),
            'orders_cancelled': self._metrics._counters.get('orders_cancelled', 0),
            'analytics': analytics_data,  # [V6.6.2++]
        }
    
    def _remote_cancel_all(self) -> None:
        """Handle remote cancel all command from Telegram."""
        logger.warning("remote_cancel_all_triggered")
        self._create_task(self._execution.cancel_all_orders(), "cancel_all_orders")
    
    def _remote_switch_v2(self) -> None:
        """[V6.7] Switch to Pricing Engine V2."""
        logger.info("remote_switch_to_v2_triggered")
        self._use_pricing_v2 = True
        self._pricing = self._pricing_v2
        self._create_task(
            self._courier.send(TelegramMessage(
                text=f"✅ 已切换到 Pricing Engine V2 (Phase 2)\n\n"
                     f"新特性:\n"
                     f"- 动态返佣 (Fee Curve)\n"
                     f"- Gamma保护 (最高15x)\n"
                     f"- 分区定价策略\n\n"
                     f"发送 /pricing_status 查看详细指标",
                priority=MessagePriority.HIGH,
            )),
            "send_switch_v2_message"
        )
    
    def _remote_switch_v1(self) -> None:
        """[V6.7] Switch to Pricing Engine V1 (fallback)."""
        logger.info("remote_switch_to_v1_triggered")
        self._use_pricing_v2 = False
        self._pricing = self._pricing_v1
        self._create_task(
            self._courier.send(TelegramMessage(
                text=f"✅ 已切换回 Pricing Engine V1 (Legacy)\n\n"
                     f"使用传统定价逻辑",
                priority=MessagePriority.HIGH,
            )),
            "send_switch_v1_message"
        )
    
    def _get_pricing_status(self) -> dict:
        """[V6.7] Get Phase 2 pricing metrics."""
        try:
            metrics = self._pricing_v2.get_pricing_metrics()
            return {
                'active_engine': 'V2' if self._use_pricing_v2 else 'V1',
                'current_zone': metrics.get('current_zone', 'N/A'),
                'gamma_factor': metrics.get('gamma_factor', 0.0),
                'gamma_triggers': metrics.get('gamma_triggers', 0),
                'zone_switches': metrics.get('zone_switches', 0),
                'quotes_generated': metrics.get('quotes_generated', 0),
                'btc_spot': metrics.get('btc_spot', 0.0),
                'btc_strike': metrics.get('btc_strike', 0.0),
                'moneyness_pct': metrics.get('moneyness_pct', 0.0),
                'volatility_base': metrics.get('volatility_base', 0.0),
                'volatility_adjusted': metrics.get('volatility_adjusted', 0.0),
            }
        except Exception as e:
            logger.error(
                "get_pricing_status_error",
                error=str(e),
                error_type=type(e).__name__
            )
            return {
                'active_engine': 'V2' if self._use_pricing_v2 else 'V1',
                'error': str(e),
            }
    
    def _get_breaker_status(self) -> Dict[str, Any]:
        """
        [V6.8] Get circuit breaker status for Telegram display.
        
        Returns current breaker state and statistics.
        """
        try:
            return self._circuit_breaker.get_status()
        except Exception as e:
            logger.error(
                "get_breaker_status_error",
                error=str(e),
                error_type=type(e).__name__
            )
            return {'error': str(e)}
    
    def _get_recorder_status(self) -> Dict[str, Any]:
        """
        [V7.0] Get tick recorder status for Telegram display.
        
        Returns recording statistics and status.
        """
        try:
            return self._tick_recorder.get_stats()
        except Exception as e:
            logger.error(
                "get_recorder_status_error",
                error=str(e),
                error_type=type(e).__name__
            )
            return {'error': str(e)}
    
    def _get_queue_status(self) -> Dict[str, Any]:
        """
        [V7.0 Phase 3.2A] Get queue tracker status for Telegram display.
        
        Returns queue position statistics and current order positions.
        """
        try:
            return self._queue_tracker.get_status()
        except Exception as e:
            logger.error(
                "get_queue_status_error",
                error=str(e),
                error_type=type(e).__name__
            )
            return {'error': str(e)}
    
    def _remote_recorder_toggle(self) -> None:
        """
        [V7.0] Toggle tick recorder on/off (remote command).
        
        Toggles the recorder and sends Telegram confirmation.
        """
        try:
            # Toggle enabled state
            self._tick_recorder.enabled = not self._tick_recorder.enabled
            status = "启用" if self._tick_recorder.enabled else "禁用"
            
            logger.info(
                "tick_recorder_toggled",
                enabled=self._tick_recorder.enabled,
                action=status
            )
            
            self._create_task(
                self._courier.send(TelegramMessage(
                    text=f"✅ Tick Recorder已{status}\n\n"
                         f"状态: {'🟢 运行中' if self._tick_recorder.enabled else '🔴 已停止'}\n"
                         f"已记录: {self._tick_recorder.records_written}条",
                    priority=MessagePriority.NORMAL,
                )),
                "send_recorder_toggle_message"
            )
        except Exception as e:
            logger.error(
                "recorder_toggle_failed",
                error=str(e),
                error_type=type(e).__name__
            )
            self._create_task(
                self._courier.send(TelegramMessage(
                    text=f"❌ Recorder切换失败\n\n"
                         f"错误: {str(e)}",
                    priority=MessagePriority.HIGH,
                )),
                "send_recorder_error_message"
            )
    
    def _remote_breaker_reset(self) -> None:
        """
        [V6.8] Manually reset circuit breaker (admin command).
        
        Resets the breaker and sends Telegram confirmation.
        """
        try:
            success = self._circuit_breaker.manual_reset()
            if success:
                logger.warning(
                    "circuit_breaker_manually_reset",
                    admin_action=True
                )
                self._create_task(
                    self._courier.send(TelegramMessage(
                        text=f"✅ 熔断器已手动重置\n\n"
                             f"交易已恢复，请谨慎监控",
                        priority=MessagePriority.HIGH,
                    )),
                    "send_breaker_reset_message"
                )
            else:
                self._create_task(
                    self._courier.send(TelegramMessage(
                        text=f"ℹ️ 熔断器未触发\n\n"
                             f"当前状态：正常运行",
                        priority=MessagePriority.NORMAL,
                    )),
                    "send_breaker_status_message"
                )
        except Exception as e:
            logger.error(
                "breaker_reset_failed",
                error=str(e),
                error_type=type(e).__name__
            )
            self._create_task(
                self._courier.send(TelegramMessage(
                    text=f"❌ 熔断器重置失败\n\n"
                         f"错误: {str(e)}",
                    priority=MessagePriority.HIGH,
                )),
                "send_breaker_error_message"
            )
    
    def _on_risk_event(self, event: RiskEvent) -> None:
        """Handle risk event from Shield."""
        self._create_task(self._courier.send_risk_event(event), "send_risk_event")
    
    def _on_exit_signal(self, reason: str) -> None:
        """Handle exit signal from Shield."""
        logger.warning("exit_signal", reason=reason)
    
    def _on_fill(self, order, fill_amount: float) -> None:
        """
        Handle order fill.
        
        [V6.8]: Update circuit breaker statistics
        [V7.0]: Record fill event to tick recorder
        """
        self._execution.handle_fill(order, fill_amount)
        logger.info(
            "order_filled",
            order_id=order.order_id,
            amount=fill_amount,
        )
        
        # [V6.8] Update circuit breaker with successful API call
        self._circuit_breaker.on_api_call(success=True)
        
        # [V7.0] Record fill event to tick recorder
        if self._tick_recorder and self._tick_recorder.enabled:
            # Determine fill event type from order side and token
            side = order.side.name  # "BUY" or "SELL"
            token_id = order.token_id
            yes_token_id = self._current_market.token_ids[0]
            
            # Map to fill_event string
            if token_id == yes_token_id:
                fill_event = f"YES_{side}_FILLED"  # "YES_BUY_FILLED" or "YES_SELL_FILLED"
            else:
                fill_event = f"NO_{side}_FILLED"  # "NO_BUY_FILLED" or "NO_SELL_FILLED"
            
            # Get current market state for fill tick
            ref_price = self._market_data.get_reference_price() or 0.0
            basis_stats = self._market_data.get_basis_stats()
            basis = basis_stats.get("basis_current", 0.0) if basis_stats else 0.0
            
            best_yes_bid = self._execution.get_best_bid(yes_token_id)
            best_yes_ask = self._execution.get_best_ask(yes_token_id)
            no_token_id = self._current_market.token_ids[1]
            best_no_bid = self._execution.get_best_bid(no_token_id)
            best_no_ask = self._execution.get_best_ask(no_token_id)
            
            # ✅ FIX: Handle None (no data or stale data)
            if best_yes_bid is None:
                best_yes_bid = 0.0
            if best_yes_ask is None:
                best_yes_ask = 0.0
            if best_no_bid is None:
                best_no_bid = 0.0
            if best_no_ask is None:
                best_no_ask = 0.0
            
            yes_pos, no_pos = self._execution.get_position()
            
            # Create fill tick record
            from .tick_recorder import create_tick_record
            fill_tick = create_tick_record(
                timestamp=time.time(),
                # Market data (at fill time)
                binance_price=self._market_data.get_price("binance") or 0.0,
                coinbase_price=self._market_data.get_price("coinbase") or 0.0,
                fused_price=ref_price,
                basis=basis,
                # Orderbook
                best_yes_bid=best_yes_bid,
                best_yes_ask=best_yes_ask,
                best_no_bid=best_no_bid,
                best_no_ask=best_no_ask,
                # Fill event (the key!)
                fill_event=fill_event,
                fill_amount=fill_amount,
                fill_price=order.price,
                # Position (after fill)
                yes_position=yes_pos,
                no_position=no_pos,
                # Risk
                guard_mode=self._guard.state.operation_mode.name,
                circuit_breaker_state=self._circuit_breaker.state.name,
                # Performance
                latency_ms=self._market_data.get_latency("coinbase"),
            )
            
            self._tick_recorder.record(fill_tick)
    
    async def _ensure_market_inventory(self, market: MarketMetadata) -> None:
        """
        [V7.1] Ensure sufficient inventory for new market.
        
        Called when market changes to verify we have enough YES+NO tokens.
        """
        try:
            required_size = self.settings.inventory_initial_usd
            success = await self._inventory_manager.ensure_inventory(
                market,
                required_size
            )
            
            if not success:
                logger.error(
                    "inventory_ensure_failed",
                    market_id=market.market_id[:8],
                    required=f"{required_size:.2f}",
                )
                await self._courier.send_error(
                    f"❌ 库存准备失败\n"
                    f"市场: {market.market_id[:8]}\n"
                    f"需要: ${required_size:.2f}\n"
                    f"请手动Split USDC或检查余额",
                    "Inventory"
                )
            else:
                logger.info(
                    "inventory_ensured",
                    market_id=market.market_id[:8],
                    status="READY"
                )
        except asyncio.TimeoutError:
            logger.warning(
                "ensure_inventory_timeout",
                action="continue_without_inventory_check"
            )
        except (ConnectionError, OSError) as e:
            logger.warning(
                "ensure_inventory_network_error",
                error=str(e)[:100],
                action="continue_without_inventory_check"
            )
        except Exception as e:
            logger.error(
                "ensure_inventory_error",
                error=str(e),
                error_type=type(e).__name__
            )
    
    def _get_inventory_status(self) -> Dict[str, Any]:
        """
        [V7.1] Get inventory manager status for Telegram.
        
        Returns:
            Dict with inventory status
        """
        if not self._inventory_manager.enabled:
            return {"enabled": False, "status": "DISABLED"}
        
        state = self._inventory_manager.get_state()
        
        return {
            "enabled": True,
            "yes_balance": f"{state.yes_balance:.2f}",
            "no_balance": f"{state.no_balance:.2f}",
            "usdc_balance": f"{state.usdc_balance:.2f}",
            "min_balance": f"{state.min_balance:.2f}",
            "split_count": state.split_count,
            "merge_count": state.merge_count,
            "redeem_count": state.redeem_count,
            "last_check": f"{time.time() - state.last_check_time:.0f}s ago",
            "last_rebalance": f"{time.time() - state.last_rebalance_time:.0f}s ago" 
                if state.last_rebalance_time > 0 else "never",
        }
    
    def _on_heartbeat_stale(self, feed_name: str, age_seconds: float) -> None:
        """
        Handle heartbeat stale event (V6.6.1).
        When a data feed goes stale (no updates within timeout),
        halt trading and send Telegram alert.
        """
        logger.error(
            "heartbeat_stale_halt",
            feed=feed_name,
            age_seconds=f"{age_seconds:.1f}",
            action="HALTING",
        )
        
        # Halt the guard to stop trading
        self._guard.halt(f"数据源心跳超时: {feed_name} ({age_seconds:.1f}秒无更新)")
        
        # Send Telegram alert
        self._create_task(self._courier.send_error(
            f"⚠ 数据源心跳超时\n"
            f"数据源: {feed_name}\n"
            f"无更新时间: {age_seconds:.1f}秒\n"
            f"操作: 已暂停交易",
            "Heartbeat"
        ), "send_heartbeat_error")


async def main() -> None:
    """Main entry point."""
    # Create bot instance
    bot = IronDome()
    shutdown_triggered = False
    
    # Setup signal handlers
    loop = asyncio.get_running_loop()
    
    def signal_handler():
        nonlocal shutdown_triggered
        if not shutdown_triggered:
            shutdown_triggered = True
            logger.info("shutdown_signal_received")
            asyncio.create_task(bot.stop())
    
    # Platform-specific signal handling
    if sys.platform != 'win32':
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, signal_handler)
    else:
        # Windows: use traditional signal handling
        def win_signal_handler(signum, frame):
            signal_handler()
        signal.signal(signal.SIGINT, win_signal_handler)
        signal.signal(signal.SIGTERM, win_signal_handler)
    
    try:
        await bot.start()
    except KeyboardInterrupt:
        logger.info("keyboard_interrupt")
        if not shutdown_triggered:
            await bot.stop()
    except Exception as e:
        logger.error(
            "fatal_error",
            error=str(e),
            error_type=type(e).__name__,
            exc_info=True
        )
        if not shutdown_triggered:
            await bot.stop()
        raise


if __name__ == "__main__":
    asyncio.run(main())
