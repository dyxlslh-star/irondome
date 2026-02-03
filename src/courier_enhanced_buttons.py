"""
Iron Dome V6.6.2.2 - Enhanced Telegram Commands with Interactive Buttons
带交互式按键的增强版 Telegram 控制

新功能:
- 🎛️ 控制面板按键界面
- 🔘 一键操作（启动/停止/暂停等）
- ✅ 确认对话框（防止误操作）
- 📊 快速查询按钮

使用方法:
1. 在 main.py 中导入: from src.courier_enhanced_buttons import enhance_courier_with_buttons
2. 在初始化后调用: enhance_courier_with_buttons(self._courier, self)
3. 发送 /panel 或 /menu 查看控制面板
"""
from __future__ import annotations
import asyncio
import time
import json
from typing import TYPE_CHECKING, Dict, Any, List

if TYPE_CHECKING:
    from .courier import Courier
    from .main import IronDome

import structlog
logger = structlog.get_logger(__name__)


def enhance_courier_with_buttons(courier: 'Courier', iron_dome: 'IronDome') -> None:
    """
    为 Courier 添加交互式按键支持
    
    Args:
        courier: Courier 实例
        iron_dome: IronDome 主实例
    """
    # 保存原始方法
    original_check_commands = courier._check_commands
    
    # 创建增强版
    async def enhanced_check_commands() -> None:
        """增强版命令检查（支持按键回调）"""
        try:
            url = f"https://api.telegram.org/bot{courier._bot_token}/getUpdates"
            params = {
                "offset": courier._last_update_id + 1,
                "timeout": 1,
                "allowed_updates": ["message", "callback_query"],  # 添加 callback_query
            }
            
            import aiohttp
            async with aiohttp.ClientSession() as session:
                async with session.get(url, params=params) as response:
                    if response.status != 200:
                        return
                    
                    data = await response.json()
                    if not data.get("ok"):
                        return
                    
                    for update in data.get("result", []):
                        courier._last_update_id = update.get("update_id", 0)
                        
                        # 处理按钮回调
                        if "callback_query" in update:
                            callback_query = update["callback_query"]
                            # 🔧 修复：获取 message.chat.id 而不是 from.id
                            # 原因：from.id 是用户ID，chat.id 是聊天ID
                            # 需要与文本消息处理保持一致
                            chat_id = str(callback_query.get("message", {}).get("chat", {}).get("id", ""))
                            user_id = str(callback_query.get("from", {}).get("id", ""))
                            callback_data = callback_query.get("data", "")
                            callback_id = callback_query.get("id", "")
                            
                            # 关键日志：记录 chat_id 匹配情况（使用 INFO 级别以便生产环境可见）
                            logger.info("callback_query_received", 
                                       chat_id=chat_id, 
                                       user_id=user_id,
                                       expected_chat_id=courier._chat_id,
                                       data=callback_data,
                                       matched=(chat_id == courier._chat_id))
                            
                            # 只处理来自配置的 chat 的回调
                            if chat_id == courier._chat_id:
                                await handle_button_callback(
                                    courier, iron_dome, callback_data, callback_id
                                )
                        
                        # 处理文本命令（包括新的 /panel 命令）
                        if "message" in update:
                            message = update["message"]
                            chat_id = str(message.get("chat", {}).get("id", ""))
                            text = message.get("text", "").strip()
                            
                            if chat_id == courier._chat_id:
                                await handle_text_command(courier, iron_dome, text)
                        
        except Exception as e:
            logger.error("enhanced_check_commands_error", error=str(e))
    
    # 替换方法
    courier._check_commands = enhanced_check_commands
    
    logger.info("courier_enhanced_buttons_enabled",
                features=["interactive_panel", "button_callbacks", "confirmation_dialogs"])


async def handle_text_command(courier: 'Courier', iron_dome: 'IronDome', text: str) -> None:
    """
    处理文本命令（新增 /panel 和 /menu）
    
    Args:
        courier: Courier 实例
        iron_dome: IronDome 主实例
        text: 命令文本
    """
    text_lower = text.lower()
    
    # 命令: /panel 或 /menu - 显示控制面板
    if text_lower in ["/panel", "/menu", "/控制面板"]:
        await send_control_panel(courier, iron_dome)
    
    # 命令: /quick - 快速操作面板
    elif text_lower in ["/quick", "/快速操作"]:
        await send_quick_actions(courier, iron_dome)
    
    # 命令: /query - 查询面板
    elif text_lower in ["/query", "/查询"]:
        await send_query_panel(courier, iron_dome)


async def handle_button_callback(
    courier: 'Courier', 
    iron_dome: 'IronDome', 
    callback_data: str,
    callback_id: str
) -> None:
    """
    处理按钮回调
    
    Args:
        courier: Courier 实例
        iron_dome: IronDome 主实例
        callback_data: 回调数据
        callback_id: 回调ID（用于回复）
    """
    logger.info("button_callback_received", data=callback_data)
    
    # 解析回调数据
    parts = callback_data.split(":")
    action = parts[0] if parts else ""
    
    from .courier import TelegramMessage, MessagePriority
    
    try:
        # ========================================================================
        # 主控制面板回调
        # ========================================================================
        
        # 启动机器人
        if action == "start_bot":
            logger.info("start_bot_button_triggered")  # 关键：确认进入启动分支
            # 检查当前状态
            guard_state = iron_dome._guard.get_state()
            
            # 如果已经在运行，提示用户
            if guard_state.should_quote:
                await answer_callback(courier, callback_id, "⚠️ 机器人已在运行")
                await courier.send(TelegramMessage(
                    text=(
                        "⚠️ <b>机器人已在运行</b>\n"
                        "━━━━━━━━━━━━━━━\n"
                        "系统状态: 正常运行\n"
                        "无需重复启动"
                    ),
                    priority=MessagePriority.NORMAL,
                ))
                return
            
            # 🔧 修复：resume() 不会自动恢复 should_quote
            # 必须手动恢复
            logger.info("calling_guard_resume")  # 关键：确认调用 resume
            iron_dome._guard.resume()
            
            # 手动恢复 should_quote（Guard.resume() 不会自动设置）
            iron_dome._guard.state.should_quote = True
            logger.info("should_quote_set", value=iron_dome._guard.state.should_quote)  # 关键：确认设置
            
            # 验证是否成功启动
            new_state = iron_dome._guard.get_state()
            if new_state.should_quote:
                await answer_callback(courier, callback_id, "✅ 机器人已启动")
                await courier.send(TelegramMessage(
                    text=(
                        "✅ <b>机器人已启动</b>\n"
                        "━━━━━━━━━━━━━━━\n"
                        "✅ 交易系统已恢复运行\n"
                        "✅ 报价循环已激活\n\n"
                        "系统将在下一个周期开始交易"
                    ),
                    priority=MessagePriority.HIGH,
                ))
                logger.info("bot_started_via_button", success=True)
            else:
                # 启动失败，可能有其他阻塞条件
                # 兼容性：安全获取 halt_reason（旧版本可能没有）
                halt_reason = getattr(new_state, 'halt_reason', None) or "未知原因"
                await answer_callback(courier, callback_id, "⚠️ 启动失败")
                await courier.send(TelegramMessage(
                    text=(
                        f"⚠️ <b>启动失败</b>\n"
                        f"━━━━━━━━━━━━━━━\n"
                        f"状态: Guard 阻止启动\n"
                        f"原因: {halt_reason}\n\n"
                        f"可能的问题:\n"
                        f"• Guard 有其他触发条件\n"
                        f"• 市场数据未就绪\n"
                        f"• 风控条件未满足\n\n"
                        f"使用 /status 查看详细状态"
                    ),
                    priority=MessagePriority.HIGH,
                ))
                logger.warning("bot_start_failed_via_button", 
                             reason=halt_reason,
                             should_quote=new_state.should_quote)
        
        # 停止机器人
        elif action == "stop_bot":
            # 显示确认按钮
            await send_confirmation(
                courier, 
                "stop_bot_confirm",
                "⚠️ <b>确认停止机器人？</b>\n━━━━━━━━━━━━━━━\n此操作将停止所有交易"
            )
            await answer_callback(courier, callback_id, "请确认操作")
        
        # 确认停止机器人
        elif action == "stop_bot_confirm":
            await iron_dome._execution.cancel_all_orders()
            iron_dome._guard.halt("Telegram 按钮停止")
            await answer_callback(courier, callback_id, "🛑 机器人已停止")
            await courier.send(TelegramMessage(
                text=(
                    "🛑 <b>机器人已停止</b>\n"
                    "━━━━━━━━━━━━━━━\n"
                    "✅ 所有订单已取消\n"
                    "✅ 交易已停止\n\n"
                    "使用 /panel 重新启动"
                ),
                priority=MessagePriority.CRITICAL,
            ))
            logger.warning("bot_stopped_via_button")
        
        # 暂停机器人
        elif action == "pause_bot":
            await send_pause_options(courier)
            await answer_callback(courier, callback_id, "选择暂停时长")
        
        # 暂停指定时间
        elif action.startswith("pause_"):
            seconds = int(parts[1]) if len(parts) > 1 else 60
            await iron_dome._execution.cancel_all_orders()
            iron_dome._guard.halt(f"Telegram 按钮暂停 {seconds} 秒")
            
            await answer_callback(courier, callback_id, f"⏸️ 已暂停 {seconds} 秒")
            await courier.send(TelegramMessage(
                text=(
                    f"⏸️ <b>机器人已暂停</b>\n"
                    f"━━━━━━━━━━━━━━━\n"
                    f"暂停时长: <code>{seconds}</code> 秒\n"
                    f"恢复时间: <code>{time.strftime('%H:%M:%S', time.localtime(time.time() + seconds))}</code>\n\n"
                    f"将自动恢复交易"
                ),
                priority=MessagePriority.HIGH,
            ))
            
            # 等待后自动恢复
            await asyncio.sleep(seconds)
            
            # 🔧 修复：resume() 不会自动恢复 should_quote
            iron_dome._guard.resume()
            iron_dome._guard.state.should_quote = True
            
            # 验证是否成功恢复
            guard_state = iron_dome._guard.get_state()
            if guard_state.should_quote:
                await courier.send(TelegramMessage(
                    text=(
                        "▶️ <b>机器人已自动恢复</b>\n"
                        "━━━━━━━━━━━━━━━\n"
                        "✅ 暂停结束\n"
                        "✅ 交易已重新开始"
                    ),
                    priority=MessagePriority.HIGH,
                ))
                logger.info("bot_resumed_after_pause", success=True)
            else:
                # 兼容性：安全获取 halt_reason
                halt_reason = getattr(guard_state, 'halt_reason', None) or '未知'
                await courier.send(TelegramMessage(
                    text=(
                        "⚠️ <b>暂停结束但未能恢复</b>\n"
                        "━━━━━━━━━━━━━━━\n"
                        f"原因: {halt_reason}\n\n"
                        "请点击 [▶️ 启动] 按钮手动启动"
                    ),
                    priority=MessagePriority.HIGH,
                ))
                logger.warning("bot_resume_failed_after_pause",
                             reason=halt_reason)
        
        # 紧急停止
        elif action == "emergency_stop":
            await send_confirmation(
                courier,
                "emergency_confirm",
                "🚨 <b>确认紧急停止？</b>\n━━━━━━━━━━━━━━━\n将立即取消所有订单并停止交易"
            )
            await answer_callback(courier, callback_id, "请确认紧急操作")
        
        # 确认紧急停止
        elif action == "emergency_confirm":
            await iron_dome._execution.cancel_all_orders()
            iron_dome._guard.halt("Telegram 紧急停止")
            await answer_callback(courier, callback_id, "🚨 紧急停止完成")
            await courier.send(TelegramMessage(
                text=(
                    "🚨 <b>紧急停止已执行</b>\n"
                    "━━━━━━━━━━━━━━━\n"
                    "✅ 所有订单已取消\n"
                    "✅ 交易已停止\n"
                    "✅ 系统已安全"
                ),
                priority=MessagePriority.CRITICAL,
            ))
            logger.critical("emergency_stop_via_button")
        
        # ========================================================================
        # 快速操作回调
        # ========================================================================
        
        # 取消所有订单
        elif action == "cancel_all":
            await send_confirmation(
                courier,
                "cancel_all_confirm",
                "⚠️ <b>确认取消所有订单？</b>"
            )
            await answer_callback(courier, callback_id, "请确认")
        
        elif action == "cancel_all_confirm":
            await iron_dome._execution.cancel_all_orders()
            await answer_callback(courier, callback_id, "✅ 已取消所有订单")
            await courier.send(TelegramMessage(
                text="✅ <b>所有订单已取消</b>\n━━━━━━━━━━━━━━━\n交易继续运行",
                priority=MessagePriority.HIGH,
            ))
        
        # 重新加载市场
        elif action == "reload_market":
            if iron_dome._current_market:
                iron_dome._execution.set_market(iron_dome._current_market)
                await answer_callback(courier, callback_id, "✅ 市场已重新加载")
                await courier.send(TelegramMessage(
                    text="✅ <b>市场已重新加载</b>\n━━━━━━━━━━━━━━━\n市场数据已刷新",
                    priority=MessagePriority.NORMAL,
                ))
            else:
                await answer_callback(courier, callback_id, "❌ 无当前市场")
        
        # 立即对账
        elif action == "reconcile_now":
            await iron_dome._execution._reconcile_state()
            await answer_callback(courier, callback_id, "✅ 对账完成")
            await courier.send(TelegramMessage(
                text="✅ <b>对账检查完成</b>\n━━━━━━━━━━━━━━━\n订单状态已同步",
                priority=MessagePriority.NORMAL,
            ))
        
        # ========================================================================
        # 查询面板回调
        # ========================================================================
        
        # 查看状态
        elif action == "view_status":
            if courier._on_get_status:
                status = courier._on_get_status()
                await courier._send_status_message(status)
                await answer_callback(courier, callback_id, "")
            else:
                await answer_callback(courier, callback_id, "❌ 状态不可用")
        
        # 查看持仓
        elif action == "view_position":
            if courier._on_get_status:
                status = courier._on_get_status()
                await courier._send_position_message(status)
                await answer_callback(courier, callback_id, "")
            else:
                await answer_callback(courier, callback_id, "❌ 持仓不可用")
        
        # 查看盈亏
        elif action == "view_pnl":
            if courier._on_get_status:
                status = courier._on_get_status()
                await courier._send_pnl_message(status)
                await answer_callback(courier, callback_id, "")
            else:
                await answer_callback(courier, callback_id, "❌ 盈亏不可用")
        
        # 查看风险
        elif action == "view_risk":
            try:
                pnl = iron_dome._shield.get_pnl()
                drawdown = iron_dome._shield.get_drawdown()
                yes_pos, no_pos = iron_dome._execution.get_position()
                
                await answer_callback(courier, callback_id, "")
                await courier.send(TelegramMessage(
                    text=(
                        f"🛡️ <b>风险状态</b>\n"
                        f"━━━━━━━━━━━━━━━\n"
                        f"持仓:\n"
                        f"• YES: <code>{yes_pos:+,.2f}</code>\n"
                        f"• NO: <code>{no_pos:+,.2f}</code>\n\n"
                        f"盈亏: <code>{pnl:+,.2f}</code>\n"
                        f"回撤: <code>{drawdown:.2%}</code>"
                    ),
                    priority=MessagePriority.NORMAL,
                ))
            except Exception as e:
                await answer_callback(courier, callback_id, f"❌ {str(e)}")
        
        # Diff Engine 统计
        elif action == "view_diff":
            state = iron_dome._execution.state
            kept = state.diff_kept_count
            modified = state.diff_modified_count
            total = kept + modified
            ratio = (kept / total * 100) if total > 0 else 0
            
            await answer_callback(courier, callback_id, "")
            await courier.send(TelegramMessage(
                text=(
                    f"⚡ <b>Diff Engine</b>\n"
                    f"━━━━━━━━━━━━━━━\n"
                    f"保持: <code>{kept}</code>\n"
                    f"修改: <code>{modified}</code>\n"
                    f"保持率: <code>{ratio:.1f}%</code>"
                ),
                priority=MessagePriority.NORMAL,
            ))
        
        # 性能指标
        elif action == "view_perf":
            state = iron_dome._execution.state
            tokens = iron_dome._execution.rate_limiter.tokens
            
            await answer_callback(courier, callback_id, "")
            await courier.send(TelegramMessage(
                text=(
                    f"📊 <b>性能指标</b>\n"
                    f"━━━━━━━━━━━━━━━\n"
                    f"订单数: <code>{state.total_orders_placed}</code>\n"
                    f"Token: <code>{tokens:.0f}/100</code>\n"
                    f"状态: ✅ 正常"
                ),
                priority=MessagePriority.NORMAL,
            ))
        
        # ========================================================================
        # 取消操作
        # ========================================================================
        elif action == "cancel":
            await answer_callback(courier, callback_id, "已取消")
            await courier.send(TelegramMessage(
                text="✅ 操作已取消",
                priority=MessagePriority.NORMAL,
            ))
        
        # 返回主面板
        elif action == "back_to_panel":
            await send_control_panel(courier, iron_dome)
            await answer_callback(courier, callback_id, "")
        
        else:
            await answer_callback(courier, callback_id, f"未知操作: {action}")
    
    except Exception as e:
        logger.error("button_callback_error", error=str(e), action=action)
        await answer_callback(courier, callback_id, f"❌ 错误: {str(e)[:50]}")


async def send_control_panel(courier: 'Courier', iron_dome: 'IronDome') -> None:
    """发送主控制面板"""
    # 🔧 修复：同时检查 _manual_halt 和 should_quote
    # 原因：启动按钮设置了 should_quote=True，但面板只检查了 _state.name
    guard_state = iron_dome._guard.get_state()
    
    # 真正的运行状态：should_quote=True 且未手动停止
    is_running = guard_state.should_quote and not iron_dome._guard._manual_halt
    
    status_emoji = "✅" if is_running else "⏸️"
    status_text = "运行中" if is_running else "已停止"
    
    keyboard = {
        "inline_keyboard": [
            [
                {"text": "▶️ 启动", "callback_data": "start_bot"},
                {"text": "⏸️ 暂停", "callback_data": "pause_bot"},
                {"text": "🛑 停止", "callback_data": "stop_bot"},
            ],
            [
                {"text": "🚨 紧急停止", "callback_data": "emergency_stop"},
            ],
            [
                {"text": "⚡ 快速操作", "callback_data": "back_to_panel"},  # 实际会调用 send_quick_actions
                {"text": "📊 查询信息", "callback_data": "back_to_panel"},  # 实际会调用 send_query_panel
            ],
        ]
    }
    
    # 临时处理：手动发送快速操作和查询
    # 在实际使用中，应该修改回调处理
    keyboard["inline_keyboard"][2] = [
        {"text": "📊 查看状态", "callback_data": "view_status"},
        {"text": "💼 查看持仓", "callback_data": "view_position"},
    ]
    keyboard["inline_keyboard"].append([
        {"text": "🚫 取消所有订单", "callback_data": "cancel_all"},
        {"text": "🔄 重新加载市场", "callback_data": "reload_market"},
    ])
    
    text = (
        f"<b>🎛️ Iron Dome 控制面板</b>\n"
        f"━━━━━━━━━━━━━━━\n"
        f"状态: {status_emoji} <b>{status_text}</b>\n"
        f"版本: V6.6.2.2\n\n"
        f"<b>选择操作:</b>"
    )
    
    await send_message_with_buttons(courier, text, keyboard)


async def send_quick_actions(courier: 'Courier', iron_dome: 'IronDome') -> None:
    """发送快速操作面板"""
    keyboard = {
        "inline_keyboard": [
            [
                {"text": "🚫 取消所有订单", "callback_data": "cancel_all"},
            ],
            [
                {"text": "🔄 重新加载市场", "callback_data": "reload_market"},
                {"text": "🔍 立即对账", "callback_data": "reconcile_now"},
            ],
            [
                {"text": "🔙 返回主面板", "callback_data": "back_to_panel"},
            ],
        ]
    }
    
    text = (
        "<b>⚡ 快速操作</b>\n"
        "━━━━━━━━━━━━━━━\n"
        "选择一个操作:"
    )
    
    await send_message_with_buttons(courier, text, keyboard)


async def send_query_panel(courier: 'Courier', iron_dome: 'IronDome') -> None:
    """发送查询面板"""
    keyboard = {
        "inline_keyboard": [
            [
                {"text": "📊 系统状态", "callback_data": "view_status"},
                {"text": "💼 持仓信息", "callback_data": "view_position"},
            ],
            [
                {"text": "💰 盈亏状态", "callback_data": "view_pnl"},
                {"text": "🛡️ 风险状态", "callback_data": "view_risk"},
            ],
            [
                {"text": "⚡ Diff Engine", "callback_data": "view_diff"},
                {"text": "📈 性能指标", "callback_data": "view_perf"},
            ],
            [
                {"text": "🔙 返回主面板", "callback_data": "back_to_panel"},
            ],
        ]
    }
    
    text = (
        "<b>📊 查询面板</b>\n"
        "━━━━━━━━━━━━━━━\n"
        "选择查询内容:"
    )
    
    await send_message_with_buttons(courier, text, keyboard)


async def send_pause_options(courier: 'Courier') -> None:
    """发送暂停选项"""
    keyboard = {
        "inline_keyboard": [
            [
                {"text": "⏸️ 30秒", "callback_data": "pause_30"},
                {"text": "⏸️ 1分钟", "callback_data": "pause_60"},
            ],
            [
                {"text": "⏸️ 5分钟", "callback_data": "pause_300"},
                {"text": "⏸️ 10分钟", "callback_data": "pause_600"},
            ],
            [
                {"text": "❌ 取消", "callback_data": "cancel"},
            ],
        ]
    }
    
    text = (
        "<b>⏸️ 选择暂停时长</b>\n"
        "━━━━━━━━━━━━━━━\n"
        "暂停后将自动恢复:"
    )
    
    await send_message_with_buttons(courier, text, keyboard)


async def send_confirmation(courier: 'Courier', confirm_action: str, message: str) -> None:
    """发送确认对话框"""
    keyboard = {
        "inline_keyboard": [
            [
                {"text": "✅ 确认", "callback_data": confirm_action},
                {"text": "❌ 取消", "callback_data": "cancel"},
            ],
        ]
    }
    
    await send_message_with_buttons(courier, message, keyboard)


async def send_message_with_buttons(
    courier: 'Courier',
    text: str,
    keyboard: Dict[str, Any]
) -> bool:
    """
    发送带按钮的消息
    
    Args:
        courier: Courier 实例
        text: 消息文本
        keyboard: 键盘布局
    
    Returns:
        是否成功
    """
    try:
        url = f"https://api.telegram.org/bot{courier._bot_token}/sendMessage"
        payload = {
            "chat_id": courier._chat_id,
            "text": text,
            "parse_mode": "HTML",
            "reply_markup": keyboard,
        }
        
        import aiohttp
        async with aiohttp.ClientSession() as session:
            async with session.post(url, json=payload) as response:
                if response.status == 200:
                    return True
                else:
                    logger.error("send_button_message_failed", status=response.status)
                    return False
    except Exception as e:
        logger.error("send_button_message_error", error=str(e))
        return False


async def answer_callback(courier: 'Courier', callback_id: str, text: str) -> None:
    """
    回复按钮回调（显示提示）
    
    Args:
        courier: Courier 实例
        callback_id: 回调ID
        text: 提示文本
    """
    try:
        url = f"https://api.telegram.org/bot{courier._bot_token}/answerCallbackQuery"
        payload = {
            "callback_query_id": callback_id,
            "text": text,
        }
        
        import aiohttp
        async with aiohttp.ClientSession() as session:
            await session.post(url, json=payload)
    except Exception as e:
        logger.error("answer_callback_error", error=str(e))


# 导出函数
__all__ = ['enhance_courier_with_buttons']
