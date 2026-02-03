"""
Iron Dome V6.6 - Courier Module (Module 5: Notifications)
Text-12 Compliant Edition

Async Telegram notifications for:
- P&L updates
- Guard triggers
- Gasless operation results
- System status
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import Any, Dict, List, Optional
from collections import deque

import aiohttp
import structlog

from .config import get_settings
from .guard import GuardEvent, GuardTrigger
from .shield import RiskEvent, RiskTrigger
from typing import Callable

logger = structlog.get_logger(__name__)


# ============================================================================
# Message Types
# ============================================================================

class MessagePriority(Enum):
    """Message priority levels."""
    LOW = auto()      # Routine updates
    NORMAL = auto()   # Standard notifications
    HIGH = auto()     # Important alerts
    CRITICAL = auto() # Emergency alerts


@dataclass
class TelegramMessage:
    """Telegram message to send."""
    text: str
    priority: MessagePriority = MessagePriority.NORMAL
    parse_mode: str = "HTML"
    timestamp: float = field(default_factory=time.time)
    
    def format(self) -> str:
        """Format message with priority indicator."""
        prefix = {
            MessagePriority.LOW: "ℹ️",
            MessagePriority.NORMAL: "📊",
            MessagePriority.HIGH: "⚠️",
            MessagePriority.CRITICAL: "🚨",
        }.get(self.priority, "")
        
        return f"{prefix} {self.text}"


# ============================================================================
# Message Formatter
# ============================================================================

class MessageFormatter:
    """Formats messages for Telegram."""
    
    @staticmethod
    def format_pnl_update(
        pnl: float,
        drawdown: float,
        yes_position: float,
        no_position: float,
    ) -> TelegramMessage:
        """Format P&L update message."""
        pnl_emoji = "📈" if pnl >= 0 else "📉"
        
        text = (
            f"<b>{pnl_emoji} 盈亏更新</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"盈亏: <code>${pnl:+,.2f}</code>\n"
            f"回撤: <code>{drawdown:.1f}%</code>\n"
            f"YES 仓位: <code>{yes_position:,.2f}</code>\n"
            f"NO 仓位: <code>{no_position:,.2f}</code>"
        )
        
        return TelegramMessage(text=text, priority=MessagePriority.NORMAL)
    
    @staticmethod
    def format_guard_event(event: GuardEvent) -> TelegramMessage:
        """Format guard event message."""
        priority = MessagePriority.HIGH
        
        if event.trigger == GuardTrigger.LATENCY_CRITICAL:
            priority = MessagePriority.CRITICAL
            emoji = "🔴"
            title = "严重延迟"
        elif event.trigger == GuardTrigger.LATENCY_DEFENSIVE:
            emoji = "🟡"
            title = "防守模式"
        elif event.trigger == GuardTrigger.VELOCITY:
            emoji = "⚡"
            title = "速度守卫"
        elif event.trigger == GuardTrigger.VAMPIRE:
            priority = MessagePriority.CRITICAL
            emoji = "🧛"
            title = "吸血鬼守卫"
        elif event.trigger == GuardTrigger.MANUAL:
            emoji = "✋"
            title = "手动停止"
        else:
            emoji = "🛡️"
            title = "守卫触发"
        
        text = (
            f"<b>{emoji} {title}</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"{event.message}"
        )
        
        if event.data:
            details = "\n".join(
                f"• {k}: <code>{v}</code>"
                for k, v in event.data.items()
                if not isinstance(v, (dict, list))
            )
            if details:
                text += f"\n\n<b>详情：</b>\n{details}"
        
        return TelegramMessage(text=text, priority=priority)
    
    @staticmethod
    def format_risk_event(event: RiskEvent) -> TelegramMessage:
        """Format risk event message."""
        priority = MessagePriority.HIGH
        
        if event.trigger == RiskTrigger.GAMMA_RULE:
            emoji = "⏰"
            title = "Gamma 规则"
        elif event.trigger == RiskTrigger.MAX_POSITION:
            emoji = "📊"
            title = "头寸限制"
        elif event.trigger == RiskTrigger.MAX_DRAWDOWN:
            priority = MessagePriority.CRITICAL
            emoji = "📉"
            title = "回撤限制"
        elif event.trigger == RiskTrigger.MANUAL_EXIT:
            emoji = "🚪"
            title = "手动退出"
        else:
            emoji = "⚠️"
            title = "风险警报"
        
        text = (
            f"<b>{emoji} {title}</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"{event.message}"
        )
        
        if event.data:
            details = "\n".join(
                f"• {k}: <code>{v}</code>"
                for k, v in event.data.items()
                if not isinstance(v, (dict, list))
            )
            if details:
                text += f"\n\n<b>详情：</b>\n{details}"
        
        return TelegramMessage(text=text, priority=priority)
    
    @staticmethod
    def format_market_change(
        market_id: str,
        question: str,
        neg_risk: bool,
    ) -> TelegramMessage:
        """Format market change message."""
        risk_indicator = "⚡ NegRisk" if neg_risk else "✅ 标准"
        
        # Truncate question if too long
        if len(question) > 100:
            question = question[:97] + "..."
        
        text = (
            f"<b>🔄 市场変化</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"ID: <code>{market_id}</code>\n"
            f"类型: {risk_indicator}\n"
            f"问题: {question}"
        )
        
        return TelegramMessage(text=text, priority=MessagePriority.NORMAL)
    
    @staticmethod
    def format_gasless_op(
        operation: str,
        success: bool,
        tx_hash: Optional[str] = None,
        error: Optional[str] = None,
    ) -> TelegramMessage:
        """Format gasless operation result."""
        if success:
            emoji = "✅"
            status = "SUCCESS"
            priority = MessagePriority.NORMAL
        else:
            emoji = "❌"
            status = "FAILED"
            priority = MessagePriority.HIGH
        
        text = (
            f"<b>{emoji} Gasless {operation}</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"Status: {status}"
        )
        
        if tx_hash:
            text += f"\nTx: <code>{tx_hash[:16]}...</code>"
        
        if error:
            text += f"\nError: {error}"
        
        return TelegramMessage(text=text, priority=priority)
    
    @staticmethod
    def format_startup() -> TelegramMessage:
        """Format startup message."""
        text = (
            f"<b>🚀 Iron Dome V6.6 Started</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"Text-12 Compliant Edition\n"
            f"All systems operational"
        )
        
        return TelegramMessage(text=text, priority=MessagePriority.HIGH)
    
    @staticmethod
    def format_shutdown(reason: str = "Normal shutdown") -> TelegramMessage:
        """Format shutdown message."""
        text = (
            f"<b>🛑 Iron Dome Stopped</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"Reason: {reason}"
        )
        
        return TelegramMessage(text=text, priority=MessagePriority.HIGH)
    
    @staticmethod
    def format_error(error: str, context: str = "") -> TelegramMessage:
        """Format error message."""
        text = (
            f"<b>❌ Error</b>\n"
            f"━━━━━━━━━━━━━━━\n"
        )
        
        if context:
            text += f"Context: {context}\n"
        
        text += f"Error: {error}"
        
        return TelegramMessage(text=text, priority=MessagePriority.CRITICAL)


# ============================================================================
# Courier (Telegram Notifier)
# ============================================================================

@dataclass
class CourierState:
    """Courier state."""
    messages_sent: int = 0
    messages_failed: int = 0
    last_send_time: float = 0.0
    is_connected: bool = False
    queue_size: int = 0


class Courier:
    """
    Module 5: The Courier
    
    Async Telegram notifications with:
    - Message queuing
    - Rate limiting
    - Priority handling
    - Retry logic
    """
    
    def __init__(
        self,
        bot_token: Optional[str] = None,
        chat_id: Optional[str] = None,
        rate_limit_per_minute: int = 20,
    ):
        settings = get_settings()
        
        self._bot_token = bot_token or settings.telegram_bot_token
        self._chat_id = chat_id or settings.telegram_chat_id
        self._rate_limit = rate_limit_per_minute
        
        # Message queue
        self._queue: deque[TelegramMessage] = deque(maxlen=100)
        self._send_times: deque[float] = deque(maxlen=rate_limit_per_minute)
        
        # State
        self.state = CourierState()
        self._running = False
        self._task: Optional[asyncio.Task] = None
        
        # Formatter
        self.formatter = MessageFormatter()
        
        # Check if configured
        self._enabled = bool(self._bot_token and self._chat_id)
        
        # Command handling for remote control
        self._on_halt_command: Optional[Callable[[], None]] = None
        self._on_resume_command: Optional[Callable[[], None]] = None
        self._on_get_status: Optional[Callable[[], Dict[str, Any]]] = None
        self._on_cancel_all: Optional[Callable[[], None]] = None
        self._last_update_id: int = 0
        self._command_task: Optional[asyncio.Task] = None
        
        # [V6.7] Custom command callbacks for extensibility
        self._custom_callbacks: Dict[str, Callable] = {}
        
        # ✅ FIX: Message throttling to prevent Telegram 429 errors
        # Track last send time for each alert type to avoid flooding
        self._last_alert_time: Dict[str, float] = {}
        self._alert_cooldown = 60.0  # Same alert type can only be sent once per 60 seconds
        self._throttled_count = 0  # Count of throttled messages
        
        # ✅ FIX V2: Global rate limit to prevent 429 errors
        # Even with per-type cooldown, multiple alert types can still flood the API
        # This ensures minimum 10 seconds between ANY messages
        self._last_send_time = 0.0
        self._global_cooldown = 10.0  # Minimum 10 seconds between any messages
        
        if self._enabled:
            logger.info(
                "courier_initialized",
                rate_limit=rate_limit_per_minute,
                alert_cooldown=self._alert_cooldown,
                global_cooldown=self._global_cooldown,
            )
        else:
            logger.warning("courier_disabled_no_credentials")
    
    async def start(self) -> None:
        """Start the courier."""
        if not self._enabled:
            return
        
        self._running = True
        self._task = asyncio.create_task(self._send_loop())
        self._command_task = asyncio.create_task(self._command_loop())
        self.state.is_connected = True
        
        # Send startup message
        await self.send(self.formatter.format_startup())
        
        logger.info("courier_started")
    
    async def stop(self) -> None:
        """Stop the courier."""
        if not self._enabled:
            return
        
        # Send shutdown message (bypass queue)
        msg = self.formatter.format_shutdown()
        await self._send_message(msg)
        
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        if self._command_task:
            self._command_task.cancel()
            try:
                await self._command_task
            except asyncio.CancelledError:
                pass
        
        self.state.is_connected = False
        logger.info("courier_stopped")
    
    async def send(self, message: TelegramMessage) -> None:
        """
        Queue a message for sending.
        
        Args:
            message: Message to send
        """
        if not self._enabled:
            return
        
        # ✅ FIX: Check throttling before sending/queuing
        if self._should_throttle(message):
            return  # Silently drop throttled messages
        
        # Critical messages skip queue
        if message.priority == MessagePriority.CRITICAL:
            await self._send_message(message)
        else:
            self._queue.append(message)
            self.state.queue_size = len(self._queue)
    
    async def send_pnl_update(
        self,
        pnl: float,
        drawdown: float,
        yes_position: float,
        no_position: float,
    ) -> None:
        """Send P&L update."""
        msg = self.formatter.format_pnl_update(
            pnl, drawdown, yes_position, no_position
        )
        await self.send(msg)
    
    async def send_guard_event(self, event: GuardEvent) -> None:
        """Send guard event notification."""
        msg = self.formatter.format_guard_event(event)
        await self.send(msg)
    
    async def send_risk_event(self, event: RiskEvent) -> None:
        """Send risk event notification."""
        msg = self.formatter.format_risk_event(event)
        await self.send(msg)
    
    async def send_market_change(
        self,
        market_id: str,
        question: str,
        neg_risk: bool,
    ) -> None:
        """Send market change notification."""
        msg = self.formatter.format_market_change(market_id, question, neg_risk)
        await self.send(msg)
    
    async def send_gasless_op(
        self,
        operation: str,
        success: bool,
        tx_hash: Optional[str] = None,
        error: Optional[str] = None,
    ) -> None:
        """Send gasless operation result."""
        msg = self.formatter.format_gasless_op(operation, success, tx_hash, error)
        await self.send(msg)
    
    async def send_error(self, error: str, context: str = "") -> None:
        """Send error notification."""
        msg = self.formatter.format_error(error, context)
        await self.send(msg)
    
    async def _send_loop(self) -> None:
        """Main send loop with rate limiting."""
        while self._running:
            try:
                # Check if we have messages and can send
                if self._queue and self._can_send():
                    message = self._queue.popleft()
                    self.state.queue_size = len(self._queue)
                    
                    # ✅ FIX V3.1: Check global cooldown before sending from queue
                    # Messages may have been queued when global cooldown was satisfied,
                    # but now we need to enforce minimum 10s interval between actual sends
                    now = time.time()
                    if now - self._last_send_time < self._global_cooldown:
                        # Global cooldown not satisfied, put message back to queue front
                        self._queue.appendleft(message)
                        self.state.queue_size = len(self._queue)
                        # Wait for the remaining cooldown time
                        wait_time = self._global_cooldown - (now - self._last_send_time)
                        await asyncio.sleep(wait_time)
                        continue
                    
                    # Global cooldown satisfied, proceed with sending
                    await self._send_message(message)
                else:
                    await asyncio.sleep(0.5)
                    
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("courier_send_loop_error", error=str(e))
                await asyncio.sleep(1)
    
    def _can_send(self) -> bool:
        """Check if we can send (rate limiting)."""
        now = time.time()
        
        # Remove old timestamps
        cutoff = now - 60
        while self._send_times and self._send_times[0] < cutoff:
            self._send_times.popleft()
        
        return len(self._send_times) < self._rate_limit
    
    def _get_alert_type(self, message: TelegramMessage) -> str:
        """
        ✅ FIX: Extract alert type from message for throttling.
        
        Returns a key to identify the alert type for cooldown tracking.
        """
        text = message.text.lower()
        
        # Identify alert types by keywords
        if "basis_alarm" in text or "基差" in text:
            return "basis_alarm"
        elif "vampire_guard" in text or "吸血鬼" in text:
            return "vampire_guard"
        elif "oracle_guard" in text or "订单簿" in text:
            return "oracle_guard"
        elif "velocity_guard" in text or "速度" in text:
            return "velocity_guard"
        elif "latency" in text or "延迟" in text:
            return "latency_guard"
        elif "circuit_breaker" in text or "熔断" in text:
            return "circuit_breaker"
        elif "p&l" in text or "盈亏" in text:
            return "pnl_update"
        else:
            return "general"
    
    def _should_throttle(self, message: TelegramMessage) -> bool:
        """
        ✅ FIX V2: Check if message should be throttled (dual-layer throttling).
        
        Layer 1: Global cooldown - minimum time between ANY messages
        Layer 2: Per-type cooldown - same alert type cooldown period
        
        Returns True if should be throttled (blocked), False if should send.
        """
        # Critical messages are never throttled
        if message.priority == MessagePriority.CRITICAL:
            return False
        
        now = time.time()
        
        # ✅ Layer 1: Global cooldown check (new)
        # This prevents flooding even with multiple alert types
        if now - self._last_send_time < self._global_cooldown:
            self._throttled_count += 1
            if self._throttled_count % 20 == 1:  # Log every 20th throttle
                logger.debug(
                    "message_throttled_global",
                    cooldown_remaining=f"{self._global_cooldown - (now - self._last_send_time):.1f}s",
                    total_throttled=self._throttled_count
                )
            return True
        
        # ✅ Layer 2: Per-type cooldown check (existing)
        alert_type = self._get_alert_type(message)
        last_time = self._last_alert_time.get(alert_type, 0)
        
        # Check if within cooldown period for this specific alert type
        if now - last_time < self._alert_cooldown:
            self._throttled_count += 1
            if self._throttled_count % 10 == 1:  # Log every 10th throttle
                logger.debug(
                    "message_throttled_per_type",
                    alert_type=alert_type,
                    cooldown_remaining=f"{self._alert_cooldown - (now - last_time):.1f}s",
                    total_throttled=self._throttled_count
                )
            return True
        
        # Update last send time for this alert type
        self._last_alert_time[alert_type] = now
        # Note: self._last_send_time will be updated in _send_message after successful send
        return False
    
    async def _send_message(self, message: TelegramMessage) -> bool:
        """
        Send a single message to Telegram.
        
        Args:
            message: Message to send
            
        Returns:
            True if successful
        """
        if not self._enabled:
            return False
        
        try:
            url = f"https://api.telegram.org/bot{self._bot_token}/sendMessage"
            
            payload = {
                "chat_id": self._chat_id,
                "text": message.format(),
                "parse_mode": message.parse_mode,
                "disable_web_page_preview": True,
            }
            
            async with aiohttp.ClientSession() as session:
                async with session.post(url, json=payload) as response:
                    if response.status == 200:
                        self.state.messages_sent += 1
                        now = time.time()
                        self.state.last_send_time = now
                        self._send_times.append(now)
                        # ✅ FIX V2: Update global send time for rate limiting
                        self._last_send_time = now
                        return True
                    else:
                        self.state.messages_failed += 1
                        logger.error(
                            "telegram_send_failed",
                            status=response.status,
                        )
                        return False
                        
        except Exception as e:
            self.state.messages_failed += 1
            logger.error("telegram_send_error", error=str(e))
            return False
    
    def set_halt_callback(self, callback: Callable[[], None]) -> None:
        """Set callback for /halt command."""
        self._on_halt_command = callback
    
    def set_resume_callback(self, callback: Callable[[], None]) -> None:
        """Set callback for /resume command."""
        self._on_resume_command = callback
    
    def set_status_callback(self, callback: Callable[[], Dict[str, Any]]) -> None:
        """Set callback for /status and other info commands."""
        self._on_get_status = callback
    
    def set_cancel_all_callback(self, callback: Callable[[], None]) -> None:
        """Set callback for /cancel command."""
        self._on_cancel_all = callback
    
    def set_custom_callback(self, command_name: str, callback: Callable) -> None:
        """
        [V6.7] Set custom command callback for extensibility.
        
        Args:
            command_name: Name of the command (without /)
            callback: Callable to execute when command is received
        """
        self._custom_callbacks[command_name] = callback
        logger.debug("custom_callback_registered", command=command_name)
    
    async def _command_loop(self) -> None:
        """Poll for Telegram commands."""
        if not self._enabled:
            return
        
        while self._running:
            try:
                await self._check_commands()
                await asyncio.sleep(2)  # Check every 2 seconds
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("command_loop_error", error=str(e))
                await asyncio.sleep(5)
    
    async def _check_commands(self) -> None:
        """Check for new Telegram commands."""
        try:
            url = f"https://api.telegram.org/bot{self._bot_token}/getUpdates"
            params = {
                "offset": self._last_update_id + 1,
                "timeout": 1,
                "allowed_updates": ["message"],
            }
            
            async with aiohttp.ClientSession() as session:
                async with session.get(url, params=params) as response:
                    if response.status != 200:
                        return
                    
                    data = await response.json()
                    if not data.get("ok"):
                        return
                    
                    for update in data.get("result", []):
                        self._last_update_id = update.get("update_id", 0)
                        
                        message = update.get("message", {})
                        chat_id = str(message.get("chat", {}).get("id", ""))
                        text = message.get("text", "").strip().lower()
                        
                        # Only accept commands from configured chat
                        if chat_id != self._chat_id:
                            continue
                        
                        if text == "/halt" or text == "/stop":
                            logger.warning("remote_halt_command_received")
                            if self._on_halt_command:
                                self._on_halt_command()
                            await self.send(TelegramMessage(
                                text="🛑 <b>紧急停止</b>\n━━━━━━━━━━━━━━━\n已收到远程停止指令，系统已暂停所有交易。\n\n发送 /resume 恢复交易。",
                                priority=MessagePriority.CRITICAL,
                            ))
                        
                        elif text == "/resume" or text == "/start":
                            logger.info("remote_resume_command_received")
                            if self._on_resume_command:
                                self._on_resume_command()
                            await self.send(TelegramMessage(
                                text="✅ <b>恢复交易</b>\n━━━━━━━━━━━━━━━\n已收到远程恢复指令，系统已恢复正常交易。",
                                priority=MessagePriority.HIGH,
                            ))
                        
                        elif text == "/status":
                            if self._on_get_status:
                                status = self._on_get_status()
                                await self._send_status_message(status)
                            else:
                                await self.send(TelegramMessage(
                                    text=f"📊 <b>系统状态</b>\n━━━━━━━━━━━━━━━\n• 消息已发送: {self.state.messages_sent}\n• 消息失败: {self.state.messages_failed}\n• 队列大小: {self.state.queue_size}",
                                    priority=MessagePriority.NORMAL,
                                ))
                        
                        elif text == "/position" or text == "/pos":
                            if self._on_get_status:
                                status = self._on_get_status()
                                await self._send_position_message(status)
                            else:
                                await self.send(TelegramMessage(
                                    text="⚠️ <b>持仓查询</b>\n━━━━━━━━━━━━━━━\n系统状态回调未设置",
                                    priority=MessagePriority.NORMAL,
                                ))
                        
                        elif text == "/pnl" or text == "/profit":
                            if self._on_get_status:
                                status = self._on_get_status()
                                await self._send_pnl_message(status)
                            else:
                                await self.send(TelegramMessage(
                                    text="⚠️ <b>盈亏查询</b>\n━━━━━━━━━━━━━━━\n系统状态回调未设置",
                                    priority=MessagePriority.NORMAL,
                                ))
                        
                        elif text == "/market":
                            if self._on_get_status:
                                status = self._on_get_status()
                                await self._send_market_message(status)
                            else:
                                await self.send(TelegramMessage(
                                    text="⚠️ <b>市场查询</b>\n━━━━━━━━━━━━━━━\n系统状态回调未设置",
                                    priority=MessagePriority.NORMAL,
                                ))
                        
                        elif text == "/cancel" or text == "/cancelall":
                            logger.warning("remote_cancel_all_command_received")
                            if self._on_cancel_all:
                                self._on_cancel_all()
                                await self.send(TelegramMessage(
                                    text="🚫 <b>紧急撤单</b>\n━━━━━━━━━━━━━━━\n已收到撤销所有订单指令，正在执行...",
                                    priority=MessagePriority.HIGH,
                                ))
                            else:
                                await self.send(TelegramMessage(
                                    text="⚠️ <b>紧急撤单</b>\n━━━━━━━━━━━━━━━\n撤单回调未设置",
                                    priority=MessagePriority.NORMAL,
                                ))
                        
                        elif text == "/analytics" or text == "/analysis":
                            # [V6.6.2++] Show trade analytics
                            if self._on_get_status:
                                status = self._on_get_status()
                                await self._send_analytics_message(status)
                            else:
                                await self.send(TelegramMessage(
                                    text="❌ 分析功能不可用",
                                    priority=MessagePriority.NORMAL,
                                ))
                        
                        elif text == "/switch_v2" or text == "/v2":
                            # [V6.7 Phase 2] Switch to Pricing Engine V2
                            logger.info("remote_switch_v2_command_received")
                            if hasattr(self, '_custom_callbacks') and 'switch_v2' in self._custom_callbacks:
                                self._custom_callbacks['switch_v2']()
                            else:
                                await self.send(TelegramMessage(
                                    text="⚠️ Pricing V2 切换功能不可用（需要V6.7）",
                                    priority=MessagePriority.NORMAL,
                                ))
                        
                        elif text == "/switch_v1" or text == "/v1":
                            # [V6.7 Phase 2] Switch to Pricing Engine V1
                            logger.info("remote_switch_v1_command_received")
                            if hasattr(self, '_custom_callbacks') and 'switch_v1' in self._custom_callbacks:
                                self._custom_callbacks['switch_v1']()
                            else:
                                await self.send(TelegramMessage(
                                    text="⚠️ Pricing V1 切换功能不可用（需要V6.7）",
                                    priority=MessagePriority.NORMAL,
                                ))
                        
                        elif text == "/pricing_status" or text == "/pricing":
                            # [V6.7 Phase 2] Show pricing engine status
                            logger.info("remote_pricing_status_command_received")
                            if hasattr(self, '_custom_callbacks') and 'pricing_status' in self._custom_callbacks:
                                pricing_status = self._custom_callbacks['pricing_status']()
                                await self._send_pricing_status_message(pricing_status)
                            else:
                                await self.send(TelegramMessage(
                                    text="⚠️ Pricing Status 功能不可用（需要V6.7）",
                                    priority=MessagePriority.NORMAL,
                                ))
                        
                        # [V6.8] Circuit Breaker commands
                        elif text == "/breaker" or text == "/breaker_status":
                            logger.info("remote_breaker_status_command_received")
                            if hasattr(self, '_custom_callbacks') and 'breaker_status' in self._custom_callbacks:
                                breaker_status = self._custom_callbacks['breaker_status']()
                                await self._send_breaker_status_message(breaker_status)
                            else:
                                await self.send(TelegramMessage(
                                    text="⚠️ Breaker Status 功能不可用（需要V6.8）",
                                    priority=MessagePriority.NORMAL,
                                ))
                        
                        elif text == "/breaker_reset":
                            logger.warning("remote_breaker_reset_command_received")
                            if hasattr(self, '_custom_callbacks') and 'breaker_reset' in self._custom_callbacks:
                                self._custom_callbacks['breaker_reset']()
                            else:
                                await self.send(TelegramMessage(
                                    text="⚠️ Breaker Reset 功能不可用（需要V6.8）",
                                    priority=MessagePriority.NORMAL,
                                ))
                        
                        # [V7.0 Phase 3.1] Tick Recorder commands
                        elif text == "/recorder" or text == "/recorder_status":
                            logger.info("remote_recorder_status_command_received")
                            if hasattr(self, '_custom_callbacks') and 'recorder_status' in self._custom_callbacks:
                                recorder_status = self._custom_callbacks['recorder_status']()
                                await self._send_recorder_status_message(recorder_status)
                            else:
                                await self.send(TelegramMessage(
                                    text="⚠️ Recorder Status 功能不可用（需要V7.0）",
                                    priority=MessagePriority.NORMAL,
                                ))
                        
                        elif text == "/recorder_toggle":
                            logger.info("remote_recorder_toggle_command_received")
                            if hasattr(self, '_custom_callbacks') and 'recorder_toggle' in self._custom_callbacks:
                                self._custom_callbacks['recorder_toggle']()
                            else:
                                await self.send(TelegramMessage(
                                    text="⚠️ Recorder Toggle 功能不可用（需要V7.0）",
                                    priority=MessagePriority.NORMAL,
                                ))
                        
                        # [V7.0 Phase 3.2A] Queue Tracker commands
                        elif text == "/queue" or text == "/queue_status":
                            logger.info("remote_queue_status_command_received")
                            if hasattr(self, '_custom_callbacks') and 'queue_status' in self._custom_callbacks:
                                queue_status = self._custom_callbacks['queue_status']()
                                await self._send_queue_status_message(queue_status)
                            else:
                                await self.send(TelegramMessage(
                                    text="⚠️ Queue Status 功能不可用（需要V7.0 Phase 3.2A）",
                                    priority=MessagePriority.NORMAL,
                                ))
                        
                        elif text == "/help":
                            help_text = (
                                "<b>📖 命令帮助 (Iron Dome V7.0)</b>\n"
                                "━━━━━━━━━━━━━━━\n"
                                "<b>控制命令:</b>\n"
                                "• /halt, /stop - 紧急停止交易\n"
                                "• /resume, /start - 恢复交易\n"
                                "• /cancel, /cancelall - 撤销所有订单\n\n"
                                "<b>查询命令:</b>\n"
                                "• /status - 系统状态\n"
                                "• /position, /pos - 当前持仓\n"
                                "• /pnl, /profit - 盈亏状态\n"
                                "• /market - 当前市场\n"
                                "• /analytics - 📊 延迟分析报告\n\n"
                                "<b>🚀 Phase 2 (V6.7):</b>\n"
                                "• /pricing_status - 定价引擎状态\n"
                                "• /switch_v2, /v2 - 切换到V2（高级）\n"
                                "• /switch_v1, /v1 - 切换到V1（回退）\n\n"
                                "<b>🛡️ Circuit Breaker (V6.8):</b>\n"
                                "• /breaker, /breaker_status - 熔断器状态\n"
                                "• /breaker_reset - 手动重置熔断器（管理员）\n\n"
                                "<b>📊 Tick Recorder (V7.0 Phase 3.1):</b>\n"
                                "• /recorder, /recorder_status - 记录器状态\n"
                                "• /recorder_toggle - 启用/禁用记录器\n\n"
                                "<b>📊 Queue Tracker (V7.0 Phase 3.2A):</b>\n"
                                "• /queue, /queue_status - 队列位置状态\n\n"
                                "• /help - 显示此帮助"
                            )
                            await self.send(TelegramMessage(
                                text=help_text,
                                priority=MessagePriority.NORMAL,
                            ))
                        
        except Exception as e:
            logger.error("check_commands_error", error=str(e))
    
    async def _send_status_message(self, status: Dict[str, Any]) -> None:
        """Send enhanced status message."""
        uptime = status.get('uptime', 0)
        uptime_str = f"{int(uptime // 3600)}h {int((uptime % 3600) // 60)}m"
        
        guard_state = status.get('guard_state', 'UNKNOWN')
        guard_emoji = "✅" if guard_state == "NORMAL" else "⚠️" if guard_state == "DEFENSIVE" else "🔴"
        
        market_name = status.get('market_name', 'N/A')
        if len(market_name) > 50:
            market_name = market_name[:47] + "..."
        
        text = (
            f"<b>📊 系统状态</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"<b>运行状态:</b>\n"
            f"• 运行时间: <code>{uptime_str}</code>\n"
            f"• 守卫状态: {guard_emoji} <code>{guard_state}</code>\n"
            f"• 当前市场: <code>{market_name}</code>\n\n"
            f"<b>交易统计:</b>\n"
            f"• 订单已下: <code>{status.get('orders_placed', 0)}</code>\n"
            f"• 订单失败: <code>{status.get('orders_failed', 0)}</code>\n"
            f"• 订单撤销: <code>{status.get('orders_cancelled', 0)}</code>\n\n"
            f"<b>通知统计:</b>\n"
            f"• 消息已发: <code>{self.state.messages_sent}</code>\n"
            f"• 消息失败: <code>{self.state.messages_failed}</code>"
        )
        
        await self.send(TelegramMessage(text=text, priority=MessagePriority.NORMAL))
    
    async def _send_position_message(self, status: Dict[str, Any]) -> None:
        """Send position information message."""
        yes_pos = status.get('yes_position', 0.0)
        no_pos = status.get('no_position', 0.0)
        total_pos = abs(yes_pos) + abs(no_pos)
        max_pos = status.get('max_position_size', 0.0)
        
        utilization = (total_pos / max_pos * 100) if max_pos > 0 else 0
        util_emoji = "🟢" if utilization < 50 else "🟡" if utilization < 80 else "🔴"
        
        text = (
            f"<b>💼 持仓信息</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"<b>当前持仓:</b>\n"
            f"• YES: <code>{yes_pos:+,.2f}</code> USDC\n"
            f"• NO: <code>{no_pos:+,.2f}</code> USDC\n"
            f"• 总计: <code>{total_pos:,.2f}</code> USDC\n\n"
            f"<b>风险控制:</b>\n"
            f"• 最大持仓: <code>{max_pos:,.0f}</code> USDC\n"
            f"• 使用率: {util_emoji} <code>{utilization:.1f}%</code>"
        )
        
        await self.send(TelegramMessage(text=text, priority=MessagePriority.NORMAL))
    
    async def _send_pnl_message(self, status: Dict[str, Any]) -> None:
        """Send P&L information message."""
        pnl = status.get('pnl', 0.0)
        drawdown = status.get('drawdown', 0.0)
        max_drawdown = status.get('max_drawdown_percent', 0.0)
        
        pnl_emoji = "📈" if pnl >= 0 else "📉"
        dd_emoji = "🟢" if drawdown < max_drawdown * 0.5 else "🟡" if drawdown < max_drawdown * 0.8 else "🔴"
        
        text = (
            f"<b>{pnl_emoji} 盈亏报告</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"<b>盈亏状态:</b>\n"
            f"• 当前盈亏: <code>${pnl:+,.2f}</code>\n"
            f"• 回撤: {dd_emoji} <code>{drawdown:.2f}%</code>\n"
            f"• 最大回撤限制: <code>{max_drawdown:.1f}%</code>\n\n"
            f"<b>持仓:</b>\n"
            f"• YES: <code>{status.get('yes_position', 0):+,.2f}</code>\n"
            f"• NO: <code>{status.get('no_position', 0):+,.2f}</code>"
        )
        
        await self.send(TelegramMessage(text=text, priority=MessagePriority.NORMAL))
    
    async def _send_analytics_message(self, status: Dict[str, Any]) -> None:
        """
        [V6.6.2++] Send trade analytics message.
        
        Shows latency-performance relationship.
        """
        analytics = status.get('analytics')
        if not analytics:
            await self.send(TelegramMessage(
                text="❌ 分析数据不可用（系统可能刚启动）",
                priority=MessagePriority.NORMAL,
            ))
            return
        
        summary = analytics.get('summary', {})
        performance = analytics.get('performance', {})
        thresholds = analytics.get('thresholds', {})
        
        total_trades = summary.get('total_trades', 0)
        
        if total_trades < 10:
            await self.send(TelegramMessage(
                text=f"⏳ 数据不足（当前 {total_trades} 笔交易，需要至少 10 笔）",
                priority=MessagePriority.NORMAL,
            ))
            return
        
        # Build summary
        pnl_emoji = "📈" if summary.get('total_pnl', 0) >= 0 else "📉"
        
        text = (
            f"<b>📊 交易分析报告</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"<b>总体统计:</b>\n"
            f"• 总交易数: <code>{total_trades}</code>\n"
            f"• 总盈亏: {pnl_emoji} <code>${summary.get('total_pnl', 0):+,.2f}</code>\n"
            f"• 平均盈亏: <code>${summary.get('avg_pnl', 0):+,.4f}</code>/笔\n"
            f"• 胜率: <code>{summary.get('win_rate', 0)*100:.1f}%</code>\n"
            f"• 逆选率: <code>{summary.get('adverse_rate', 0)*100:.1f}%</code>\n\n"
            f"<b>延迟指标:</b>\n"
            f"• Deribit 平均: <code>{summary.get('avg_deribit_latency', 0):.1f}ms</code>\n"
            f"• API 平均: <code>{summary.get('avg_api_latency', 0):.1f}ms</code>\n\n"
        )
        
        # Add top 3 latency buckets if available
        if performance:
            text += "<b>延迟分组表现（前3）:</b>\n"
            sorted_buckets = sorted(
                performance.items(),
                key=lambda x: x[1].get('trades', 0),
                reverse=True
            )[:3]
            
            for bucket_name, stats in sorted_buckets:
                pnl_sign = "+" if stats.get('avg_pnl', 0) >= 0 else ""
                text += (
                    f"• {bucket_name}: "
                    f"{stats.get('trades', 0)}笔, "
                    f"{pnl_sign}${stats.get('avg_pnl', 0):.3f}/笔\n"
                )
            text += "\n"
        
        # Add threshold suggestions
        if thresholds:
            confidence_emoji = "🟢" if thresholds.get('confidence') == 'high' else "🟡"
            text += (
                f"<b>建议阈值 {confidence_emoji}:</b>\n"
                f"• 防御模式: <code>{thresholds.get('defensive_threshold', 0):.0f}ms</code>\n"
                f"• 停止模式: <code>{thresholds.get('stop_threshold', 0):.0f}ms</code>\n"
                f"• 置信度: <code>{thresholds.get('confidence', 'unknown')}</code>"
            )
        
        await self.send(TelegramMessage(text=text, priority=MessagePriority.NORMAL))
    
    async def _send_recorder_status_message(self, recorder_status: Dict[str, Any]) -> None:
        """
        [V7.0] Send tick recorder status message.
        
        Shows recording statistics and current file.
        """
        error = recorder_status.get('error')
        
        if error:
            await self.send(TelegramMessage(
                text=f"❌ Tick Recorder状态查询失败\n\n错误: {error}",
                priority=MessagePriority.NORMAL,
            ))
            return
        
        enabled = recorder_status.get('enabled', False)
        records_written = recorder_status.get('records_written', 0)
        records_buffered = recorder_status.get('records_buffered', 0)
        bytes_written = recorder_status.get('bytes_written', 0)
        current_file = recorder_status.get('current_file', 'N/A')
        compression_ratio = recorder_status.get('compression_ratio', '0x')
        
        # Status emoji
        status_emoji = "🟢" if enabled else "🔴"
        status_text = "运行中" if enabled else "已停止"
        
        text = (
            f"<b>📊 Tick Recorder状态 {status_emoji}</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"<b>状态:</b> {status_text}\n\n"
            f"<b>统计:</b>\n"
            f"• 已记录: <code>{records_written:,}</code> 条\n"
            f"• 缓冲中: <code>{records_buffered}</code> 条\n"
            f"• 磁盘占用: <code>{bytes_written / 1024:.1f}</code> KB\n"
            f"• 压缩比: <code>{compression_ratio}</code>\n\n"
            f"<b>当前文件:</b>\n"
            f"<code>{current_file if current_file != 'None' else 'N/A'}</code>\n\n"
        )
        
        if enabled:
            text += f"发送 /recorder_toggle 停止记录"
        else:
            text += f"发送 /recorder_toggle 开始记录"
        
        await self.send(TelegramMessage(text=text, priority=MessagePriority.NORMAL))
    
    async def _send_breaker_status_message(self, breaker_status: Dict[str, Any]) -> None:
        """
        [V6.8] Send circuit breaker status message.
        
        Shows current breaker state, daily stats, and thresholds.
        """
        error = breaker_status.get('error')
        
        if error:
            await self.send(TelegramMessage(
                text=f"❌ 熔断器状态查询失败\n\n错误: {error}",
                priority=MessagePriority.NORMAL,
            ))
            return
        
        state = breaker_status.get('state', 'UNKNOWN')
        daily_stats = breaker_status.get('daily_stats', {})
        api_health = breaker_status.get('api_health', {})
        trip_counts = breaker_status.get('trip_counts', {})
        thresholds = breaker_status.get('thresholds', {})
        
        # State emoji
        state_emoji = {
            'NORMAL': '🟢',
            'WARNING': '🟡',
            'TRIPPED': '🔴',
            'COOLDOWN': '🟠'
        }.get(state, '⚪')
        
        text = (
            f"<b>🛡️ 熔断器状态 {state_emoji}</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"<b>当前状态:</b> {state}\n"
        )
        
        # If tripped, show reason
        if state == 'TRIPPED':
            tripped_by = breaker_status.get('tripped_by')
            trip_reason = breaker_status.get('trip_reason')
            cooldown_remaining_min = breaker_status.get('cooldown_remaining_min', 0)
            text += f"<b>触发原因:</b> {tripped_by}\n"
            if trip_reason:
                text += f"<b>详情:</b> {trip_reason}\n"
            text += f"<b>冷却剩余:</b> {cooldown_remaining_min:.1f} 分钟\n"
        
        text += "\n"
        
        # Daily stats
        pnl = daily_stats.get('pnl', 0.0)
        pnl_emoji = "📈" if pnl >= 0 else "📉"
        text += (
            f"<b>今日统计:</b>\n"
            f"• 盈亏: {pnl_emoji} <code>${pnl:+,.2f}</code>\n"
            f"• 交易数: <code>{daily_stats.get('trades', 0)}</code>\n"
            f"• 连败: <code>{daily_stats.get('losing_streak', 0)}</code> "
            f"(阈值: {thresholds.get('losing_streak_threshold', 10)})\n"
            f"• 连胜: <code>{daily_stats.get('winning_streak', 0)}</code>\n"
            f"• 最大持仓: <code>${daily_stats.get('max_position', 0.0):.2f}</code>\n\n"
        )
        
        # API Health
        success_rate = api_health.get('success_rate', 0.0)
        api_emoji = "✅" if success_rate >= 0.9 else "⚠️" if success_rate >= 0.7 else "❌"
        text += (
            f"<b>API健康度:</b> {api_emoji}\n"
            f"• 成功率: <code>{success_rate*100:.1f}%</code>\n"
            f"• 最近调用: <code>{api_health.get('recent_calls', 0)}</code>\n\n"
        )
        
        # Trip history
        total_trips = sum(trip_counts.values())
        if total_trips > 0:
            text += f"<b>历史熔断次数:</b> {total_trips}\n"
            for breaker_type, count in trip_counts.items():
                if count > 0:
                    text += f"• {breaker_type}: {count}次\n"
            text += "\n"
        
        # Thresholds
        text += (
            f"<b>风控阈值:</b>\n"
            f"• 最大日亏损: <code>${thresholds.get('max_daily_loss', 100):.0f}</code>\n"
            f"• 最大持仓: <code>${thresholds.get('max_position_size', 2000):.0f}</code>\n"
            f"• 连败阈值: <code>{thresholds.get('losing_streak_threshold', 10)}</code>笔\n"
            f"• API错误率: <code>{thresholds.get('api_error_rate_threshold', 0.1)*100:.0f}%</code>\n"
        )
        
        await self.send(TelegramMessage(text=text, priority=MessagePriority.NORMAL))
    
    async def _send_pricing_status_message(self, pricing_status: Dict[str, Any]) -> None:
        """
        [V6.7 Phase 2] Send pricing engine status message.
        
        Shows current pricing engine, Phase 2 metrics, and Gamma protection status.
        """
        active_engine = pricing_status.get('active_engine', 'Unknown')
        error = pricing_status.get('error')
        
        if error:
            await self.send(TelegramMessage(
                text=f"❌ 定价引擎状态查询失败\n\n错误: {error}",
                priority=MessagePriority.NORMAL,
            ))
            return
        
        # Build status message
        engine_emoji = "🚀" if active_engine == "V2" else "⚙️"
        
        text = (
            f"<b>{engine_emoji} 定价引擎状态</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"<b>当前引擎:</b> <code>{active_engine}</code>\n\n"
        )
        
        # Phase 2 metrics (only if V2 is available)
        current_zone = pricing_status.get('current_zone', 'N/A')
        gamma_factor = pricing_status.get('gamma_factor', 0.0)
        gamma_triggers = pricing_status.get('gamma_triggers', 0)
        zone_switches = pricing_status.get('zone_switches', 0)
        quotes_generated = pricing_status.get('quotes_generated', 0)
        btc_spot = pricing_status.get('btc_spot', 0.0)
        btc_strike = pricing_status.get('btc_strike', 0.0)
        moneyness_pct = pricing_status.get('moneyness_pct', 0.0)
        vol_base = pricing_status.get('volatility_base', 0.0)
        vol_adjusted = pricing_status.get('volatility_adjusted', 0.0)
        
        if active_engine == "V2":
            # Determine zone emoji
            zone_emoji = {
                'DEEP_OTM': '🔵',
                'MODERATE_OTM': '🟡',
                'ATM_CORE': '🔴'
            }.get(current_zone, '⚪')
            
            # Determine gamma status
            gamma_emoji = "🛡️" if gamma_factor > 2.0 else "✅"
            gamma_status = "激活中" if gamma_factor > 2.0 else "正常"
            
            text += (
                f"<b>Phase 2 指标:</b>\n"
                f"• 当前区域: {zone_emoji} <code>{current_zone}</code>\n"
                f"• Gamma因子: {gamma_emoji} <code>{gamma_factor:.1f}x</code> ({gamma_status})\n"
                f"• Gamma触发: <code>{gamma_triggers}次</code>\n"
                f"• 区域切换: <code>{zone_switches}次</code>\n"
                f"• 生成报价: <code>{quotes_generated}笔</code>\n\n"
                f"<b>BTC市场:</b>\n"
                f"• Spot: <code>${btc_spot:,.2f}</code>\n"
                f"• Strike: <code>${btc_strike:,.2f}</code>\n"
                f"• Moneyness: <code>{moneyness_pct:+.2f}%</code>\n\n"
                f"<b>波动率:</b>\n"
                f"• 基础: <code>{vol_base:.2f}</code>\n"
                f"• 调整后: <code>{vol_adjusted:.2f}</code>\n\n"
            )
        
        # Add switch instructions
        if active_engine == "V2":
            text += f"<b>切换引擎:</b>\n发送 /switch_v1 切换到V1（回退）"
        else:
            text += f"<b>切换引擎:</b>\n发送 /switch_v2 切换到V2（高级）"
        
        await self.send(TelegramMessage(text=text, priority=MessagePriority.NORMAL))
    
    async def _send_queue_status_message(self, queue_status: Dict[str, Any]) -> None:
        """
        [V7.0 Phase 3.2A] Send queue position tracker status message.
        
        Shows queue position statistics and current order positions.
        """
        error = queue_status.get('error')
        
        if error:
            await self.send(TelegramMessage(
                text=f"❌ Queue Tracker状态查询失败\n\n错误: {error}",
                priority=MessagePriority.NORMAL,
            ))
            return
        
        enabled = queue_status.get('enabled', False)
        running = queue_status.get('running', False)
        metrics = queue_status.get('metrics', {})
        active_orders = queue_status.get('active_orders', [])
        
        # Status emoji
        status_emoji = "🟢" if enabled else "🔴"
        status_text = "运行中" if enabled and running else "已停止" if not running else "未启用"
        
        text = (
            f"<b>📊 Queue Position Tracker {status_emoji}</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"<b>状态:</b> {status_text}\n\n"
        )
        
        total_checks = metrics.get('total_checks', 0)
        
        if total_checks == 0:
            text += "<b>数据:</b> 等待订单...\n"
        else:
            dist = metrics.get('distribution', {})
            averages = metrics.get('averages', {})
            
            text += (
                f"<b>检查次数:</b> <code>{total_checks:,}</code>\n\n"
                f"<b>位置分布:</b>\n"
                f"  🟢 前3位: <code>{dist.get('front', '0%')}</code>\n"
                f"  🟡 4-10位: <code>{dist.get('good', '0%')}</code>\n"
                f"  🟠 11-30位: <code>{dist.get('moderate', '0%')}</code>\n"
                f"  🔴 31-50位: <code>{dist.get('poor', '0%')}</code>\n"
                f"  ⚫ 50+位: <code>{dist.get('critical', '0%')}</code>\n\n"
                f"<b>平均值:</b>\n"
                f"  前方Size: <code>{averages.get('ahead_size', '0')}</code>\n"
                f"  估算位置: <code>#{averages.get('position', '0')}</code>\n\n"
            )
        
        # Active orders
        if active_orders:
            text += "<b>当前订单:</b>\n"
            for order in active_orders[:5]:  # Show max 5
                category = order.get('category', 'UNKNOWN')
                category_emoji = {
                    'FRONT': '🟢',
                    'GOOD': '🟡',
                    'MODERATE': '🟠',
                    'POOR': '🔴',
                    'CRITICAL': '⚫',
                }.get(category, '❓')
                
                side = order.get('side', '?').upper()
                price = order.get('price', 0)
                ahead_size = order.get('ahead_size', '0')
                position = order.get('position', 0)
                
                text += (
                    f"  {category_emoji} {side} @{price:.4f}\n"
                    f"     前方: <code>{ahead_size}</code>, 位置: <code>#{position}</code>\n"
                )
        else:
            text += "<b>当前订单:</b> 无活跃订单\n"
        
        await self.send(TelegramMessage(text=text, priority=MessagePriority.NORMAL))
    
    async def _send_market_message(self, status: Dict[str, Any]) -> None:
        """Send current market information message."""
        market_id = status.get('market_id', 'N/A')
        market_name = status.get('market_name', 'N/A')
        neg_risk = status.get('neg_risk', False)
        yes_price = status.get('yes_price', 0.0)
        no_price = status.get('no_price', 0.0)
        
        risk_indicator = "⚡ NegRisk" if neg_risk else "✅ 标准"
        
        if len(market_name) > 100:
            market_name = market_name[:97] + "..."
        
        text = (
            f"<b>📈 当前市场</b>\n"
            f"━━━━━━━━━━━━━━━\n"
            f"<b>市场信息:</b>\n"
            f"• ID: <code>{market_id}</code>\n"
            f"• 类型: {risk_indicator}\n"
            f"• 问题: {market_name}\n\n"
            f"<b>当前价格:</b>\n"
            f"• YES: <code>{yes_price:.4f}</code>\n"
            f"• NO: <code>{no_price:.4f}</code>"
        )
        
        await self.send(TelegramMessage(text=text, priority=MessagePriority.NORMAL))
    
    def get_state(self) -> CourierState:
        """Get courier state."""
        return self.state


# Export
__all__ = [
    "Courier",
    "CourierState",
    "TelegramMessage",
    "MessagePriority",
    "MessageFormatter",
]
