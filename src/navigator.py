"""
Iron Dome V6.6 - TurboNavigator Module (Module 0 - Upgraded)
Shadow System Edition with WebSocket Real-Time Market Discovery

Implements "Local Cache + Event-Driven" architecture:
- Fast Lane: WebSocket push (<1ms latency)
- Slow Lane: REST API poll (backup, every 5s)
- BTC-only filtering
- Thread-safe cache
- Automatic reconnection
"""

from __future__ import annotations

import asyncio
import time
import json
import re
from dataclasses import dataclass, field
from typing import Callable, Optional, List, Dict, Any
from collections import OrderedDict
from datetime import datetime, timezone

import aiohttp
import websockets
import orjson
import structlog

try:
    import dateutil.parser
except ImportError:
    dateutil = None
    structlog.get_logger(__name__).warning(
        "dateutil_not_installed",
        message="python-dateutil not found, time-based filtering will use fallback"
    )

from .config import (
    get_settings,
    MarketMetadata,
    TokenId,
    ConditionId,
    MarketId,
)

logger = structlog.get_logger(__name__)


@dataclass
class MarketCandidate:
    """Candidate market for trading."""
    market_id: str
    condition_id: str
    token_ids: tuple[str, str]
    neg_risk: bool
    expiry_timestamp: int
    question: str
    volume_24h: float
    liquidity: float
    spread: float
    strike_price: Optional[float] = None
    is_above_market: bool = True
    is_up_or_down: bool = False  # ⭐ V7.2: "Up or Down" market flag
    
    def to_metadata(self) -> MarketMetadata:
        """Convert to MarketMetadata."""
        return MarketMetadata(
            market_id=self.market_id,
            condition_id=self.condition_id,
            token_ids=self.token_ids,
            neg_risk=self.neg_risk,
            expiry_timestamp=self.expiry_timestamp,
            question=self.question,
            strike_price=self.strike_price,
            is_above_market=self.is_above_market,
            is_up_or_down=self.is_up_or_down,  # ⭐ 传递标志
            liquidity=self.liquidity,  # ✅ V7.2: 传递流动性 (动态滑点)
        )


@dataclass
class NavigatorState:
    """Navigator internal state."""
    current_market: Optional[MarketMetadata] = None
    next_market: Optional[MarketMetadata] = None
    last_poll_time: float = 0.0
    poll_count: int = 0
    rotation_pending: bool = False
    
    # Market candidates cache
    candidates: List[MarketCandidate] = field(default_factory=list)


class TurboNavigator:
    """
    Module 0: The TurboNavigator (Shadow System Edition)
    
    Responsible for:
    - Real-time market discovery via WebSocket (<1ms latency)
    - Backup polling via REST API (every 5s)
    - BTC-only filtering
    - Thread-safe local cache
    - Atomic market rotation
    
    Architecture:
    - Fast Lane (Push): WebSocket listener for new_market events
    - Slow Lane (Pull): REST API polling for consistency
    - Cache: Thread-safe OrderedDict with asyncio.Lock
    """
    
    def __init__(
        self,
        on_market_change: Optional[Callable[[MarketMetadata], None]] = None,
        on_rotation_warning: Optional[Callable[[MarketMetadata, int], None]] = None,
    ):
        self.settings = get_settings()
        self.state = NavigatorState()
        
        # HTTP Session for REST API
        self._http_session: Optional[aiohttp.ClientSession] = None
        
        # WebSocket connection
        self._ws_connection: Optional[websockets.WebSocketClientProtocol] = None
        
        # Thread-safe cache
        self._cache_lock = asyncio.Lock()
        self.active_markets_cache: OrderedDict[str, MarketCandidate] = OrderedDict()
        
        # Background tasks
        self._running = False
        self._ws_task: Optional[asyncio.Task] = None
        self._poll_task: Optional[asyncio.Task] = None
        self._heartbeat_task: Optional[asyncio.Task] = None
        
        # Callbacks
        self._on_market_change = on_market_change
        self._on_rotation_warning = on_rotation_warning
        
        # Configuration
        self._poll_interval = 5  # Backup polling every 5 seconds
        # ⚠️ CRITICAL FIX: Force int conversion to prevent 'str' vs 'int' comparison error
        self._pre_expiry_rotation = int(self.settings.pre_expiry_rotation)
        
        # WebSocket configuration
        self._ws_url = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
        self._ws_reconnect_delay = 1  # Start with 1 second
        self._ws_max_reconnect_delay = 60  # Max 60 seconds
        self._ws_heartbeat_timeout = 60  # 60 seconds without message = reconnect (increased from 10s)
        self._last_ws_message_time = 0.0
        
        # Statistics
        self._ws_events_received = 0
        self._ws_reconnect_count = 0
        self._markets_discovered_via_ws = 0
        self._markets_discovered_via_rest = 0
        
        logger.info(
            "turbo_navigator_initialized",
            poll_interval=self._poll_interval,
            pre_expiry_rotation=self._pre_expiry_rotation,
            ws_url=self._ws_url,
        )
    
    async def start(self) -> None:
        """Start the TurboNavigator (both Fast Lane and Slow Lane)."""
        if self._running:
            logger.warning("turbo_navigator_already_running")
            return
        
        self._running = True
        
        # Clear cache on start to prevent zombie data
        self.active_markets_cache.clear()
        self._markets_discovered_via_ws = 0
        self._markets_discovered_via_rest = 0
        self._ws_events_received = 0
        self._ws_reconnect_count = 0
        
        logger.info("turbo_navigator_cache_cleared")
        
        # Initialize HTTP session for REST API
        self._http_session = aiohttp.ClientSession(
            headers={"Accept": "application/json"},
            json_serialize=lambda x: orjson.dumps(x).decode(),
            connector=aiohttp.TCPConnector(
                limit=10,
                ttl_dns_cache=300,
                keepalive_timeout=30,
            ),
        )
        
        # Initial REST poll to populate cache
        await self._poll_markets_rest()
        
        # Start background tasks
        self._ws_task = asyncio.create_task(self._ws_listener_loop())
        self._poll_task = asyncio.create_task(self._rest_polling_loop())
        self._heartbeat_task = asyncio.create_task(self._heartbeat_monitor())
        
        logger.info(
            "turbo_navigator_started",
            cache_size=len(self.active_markets_cache),
        )
    
    async def stop(self) -> None:
        """Stop the TurboNavigator gracefully."""
        self._running = False
        
        # Cancel all tasks
        for task in [self._ws_task, self._poll_task, self._heartbeat_task]:
            if task:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        
        self._ws_task = None
        self._poll_task = None
        self._heartbeat_task = None
        
        # Close WebSocket
        if self._ws_connection:
            try:
                await self._ws_connection.close()
            except Exception as e:
                logger.debug("ws_close_error", error=str(e)[:100])
            self._ws_connection = None
        
        # Close HTTP session
        if self._http_session:
            await self._http_session.close()
            self._http_session = None
        
        logger.info(
            "turbo_navigator_stopped",
            ws_events_received=self._ws_events_received,
            ws_reconnect_count=self._ws_reconnect_count,
            markets_via_ws=self._markets_discovered_via_ws,
            markets_via_rest=self._markets_discovered_via_rest,
        )
    
    # ========== Fast Lane: WebSocket Listener (The Shadow System) ==========
    
    async def _ws_listener_loop(self) -> None:
        """
        Fast Lane: WebSocket listener for real-time new_market events.
        Implements automatic reconnection with exponential backoff.
        """
        reconnect_delay = self._ws_reconnect_delay
        
        while self._running:
            try:
                logger.info("ws_connecting", url=self._ws_url)
                
                async with websockets.connect(
                    self._ws_url,
                    ping_interval=20,
                    ping_timeout=10,
                    close_timeout=5,
                ) as websocket:
                    self._ws_connection = websocket
                    self._last_ws_message_time = time.time()
                    
                    # Send subscription message (THE SECRET SAUCE)
                    # CRITICAL: Do NOT include "assets_ids" (even as empty list)
                    subscribe_payload = {
                        "type": "market",
                        "custom_feature_enabled": True,
                    }
                    
                    await websocket.send(json.dumps(subscribe_payload))
                    
                    logger.info(
                        "ws_connected",
                        reconnect_count=self._ws_reconnect_count,
                        payload=subscribe_payload,
                    )
                    
                    # Reset reconnect delay on successful connection
                    reconnect_delay = self._ws_reconnect_delay
                    
                    # Listen for messages
                    async for message in websocket:
                        if not self._running:
                            break
                        
                        self._last_ws_message_time = time.time()
                        self._ws_events_received += 1
                        
                        try:
                            data = json.loads(message)
                            await self._handle_ws_event(data)
                        except json.JSONDecodeError as e:
                            logger.error("ws_json_decode_error", error=str(e))
                        except Exception as e:
                            logger.error("ws_event_handler_error", error=str(e))
            
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(
                    "ws_connection_error",
                    error=str(e),
                    reconnect_delay=reconnect_delay,
                )
                self._ws_reconnect_count += 1
            
            finally:
                self._ws_connection = None
            
            # Exponential backoff for reconnection
            if self._running:
                await asyncio.sleep(reconnect_delay)
                reconnect_delay = min(reconnect_delay * 2, self._ws_max_reconnect_delay)
    
    async def _handle_ws_event(self, data: Dict[str, Any]) -> None:
        """Handle WebSocket event (primarily new_market events)."""
        event_type = data.get("event_type")
        
        if event_type == "new_market":
            # Extract market data
            market_id = data.get("market")
            condition_id = data.get("id")  # This is actually the condition_id
            question = data.get("question", "")
            asset_ids = data.get("assets_ids", [])
            
            # ========== Enhanced Filtering (V6.6.2+) ==========
            # Note: WebSocket events may not include full timestamp data
            # Use time-based filter if available, fallback to keyword matching
            
            # Create a market dict for filtering
            market_dict = {
                "id": market_id,
                "question": question,
                "description": data.get("description", ""),
                "end_date_iso": data.get("end_date_iso") or data.get("endDateIso"),
                "liquidity": data.get("liquidity", 0),
            }
            
            # Apply the enhanced filter
            if not self._is_target_market(market_dict):
                logger.debug(
                    "ws_market_rejected",
                    question=question[:50],
                    reason="filter_criteria_not_met"
                )
                return
            
            # Validate required fields
            if not all([market_id, condition_id, asset_ids]):
                logger.warning(
                    "ws_market_incomplete_data",
                    market_id=market_id,
                    condition_id=condition_id,
                    asset_ids=asset_ids,
                )
                return
            
            if len(asset_ids) != 2:
                logger.warning(
                    "ws_market_invalid_asset_count",
                    asset_ids=asset_ids,
                )
                return
            
            # Create market candidate
            strike_price, is_above_market, is_up_or_down = self._parse_market_params(question)
            
            # ✅ V7.2: For "Up or Down" markets, strike will be set later from current price
            if is_up_or_down:
                logger.info(
                    "ws_up_or_down_market_detected",
                    question=question[:60],
                    note="strike_price_will_be_dynamic"
                )
            
            candidate = MarketCandidate(
                market_id=market_id,
                condition_id=condition_id,
                token_ids=(asset_ids[0], asset_ids[1]),
                neg_risk=False,  # Will be updated by REST poll if needed
                expiry_timestamp=0,  # Will be updated by REST poll
                question=question,
                volume_24h=0.0,  # Will be updated by REST poll
                liquidity=0.0,  # Will be updated by REST poll
                spread=0.0,  # Will be updated by REST poll
                strike_price=strike_price,
                is_above_market=is_above_market,
                is_up_or_down=is_up_or_down,  # ⭐ V7.2
            )
            
            # Add to cache (thread-safe)
            async with self._cache_lock:
                self.active_markets_cache[condition_id] = candidate
            
            self._markets_discovered_via_ws += 1
            
            logger.info(
                "ws_new_market_discovered",
                condition_id=condition_id,
                question=question[:80],
                market_id=market_id,
                cache_size=len(self.active_markets_cache),
            )
        
        else:
            # Log other event types for debugging
            logger.debug("ws_event_received", event_type=event_type)
    
    async def _heartbeat_monitor(self) -> None:
        """
        Monitor WebSocket heartbeat and force reconnect if stale.
        
        ✅ FIX P0-19: Check periodically instead of sleeping for full timeout
        """
        check_interval = min(10.0, self._ws_heartbeat_timeout / 6)  # Check every 10s or 1/6 of timeout
        
        while self._running:
            await asyncio.sleep(check_interval)  # ✅ FIX: Check frequently (not wait full timeout)
            
            if self._ws_connection and self._last_ws_message_time > 0:
                time_since_last_message = time.time() - self._last_ws_message_time
                
                if time_since_last_message > self._ws_heartbeat_timeout:
                    logger.warning(
                        "ws_heartbeat_timeout",
                        time_since_last_message=time_since_last_message,
                    )
                    
                    # Force reconnect by closing connection
                    try:
                        await self._ws_connection.close()
                    except Exception as e:
                        logger.debug("ws_reconnect_close_error", error=str(e)[:100])
                    
                    self._ws_connection = None
    
    # ========== Slow Lane: REST API Polling (Backup) ==========
    
    async def _rest_polling_loop(self) -> None:
        """
        Slow Lane: REST API polling every 5 seconds.
        Purpose: Backup/consistency check in case WebSocket drops packets.
        """
        while self._running:
            try:
                await asyncio.sleep(self._poll_interval)
                await self._poll_markets_rest()
                self._check_rotation()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("rest_poll_error", error=str(e))
                await asyncio.sleep(1)
    
    async def _poll_markets_rest(self) -> None:
        """Poll Gamma API for active markets (backup method)."""
        if not self._http_session:
            return
        
        try:
            url = f"{self.settings.gamma_api_url}/markets"
            params = {
                "active": "true",
                "closed": "false",
                "limit": 100,
                # ✅ HOTFIX: 使用 15M 市场专属标签 (Tag ID 102467)
                # 这是 15 分钟加密货币价格预测市场的唯一标识
                # 返回: btc-updown-15m, eth-updown-15m, sol-updown-15m, xrp-updown-15m
                "tag_id": "102467",        # 15M 市场专属标签
                "order": "endDate",        # 按到期时间排序（最早到期的在前）
                "ascending": "true",       # 升序排列
            }
            
            async with self._http_session.get(url, params=params) as response:
                if response.status != 200:
                    logger.error(
                        "rest_api_error",
                        status=response.status,
                        url=url,
                    )
                    return
                
                data = await response.read()
                markets = orjson.loads(data)
            
            self.state.last_poll_time = time.time()
            self.state.poll_count += 1
            
            # Process and update cache
            await self._process_markets_rest(markets)
            
            logger.debug(
                "rest_markets_polled",
                count=len(markets),
                cache_size=len(self.active_markets_cache),
            )
            
        except aiohttp.ClientError as e:
            logger.error("rest_api_connection_error", error=str(e))
        except orjson.JSONDecodeError as e:
            logger.error("rest_api_parse_error", error=str(e))
    
    async def _process_markets_rest(self, markets: List[Dict[str, Any]]) -> None:
        """Process REST API markets and update cache."""
        candidates = []
        
        for market in markets:
            try:
                # ========== Enhanced Filtering (V6.6.2+) ==========
                # Apply the time-based filter FIRST (Fail Fast principle)
                # This will reject non-crypto and wrong-timeframe markets early
                
                if not self._is_target_market(market):
                    # Market rejected by enhanced filter
                    # (already logged in _is_target_market if needed)
                    continue
                
                # Market passed the enhanced filter
                # Now extract remaining fields for candidate creation
                question = market.get("question", "")
                strike_price, is_above_market, is_up_or_down = self._parse_market_params(question)
                
                # Extract condition_id and token_ids
                condition_id = market.get("conditionId", "")
                clob_token_ids = market.get("clobTokenIds", "")
                
                if not condition_id or not clob_token_ids:
                    continue
                
                # Parse token IDs (they come as JSON string)
                try:
                    token_ids = orjson.loads(clob_token_ids)
                    if len(token_ids) != 2:
                        continue
                except Exception as e:
                    logger.debug("token_ids_parse_error", market_id=market.get("id", "")[:8], error=str(e)[:50])
                    continue
                
                # Extract other fields
                market_id = market.get("id", "")
                neg_risk = market.get("negRisk", False)
                
                # Parse end date
                # ⚠️ 优先使用完整时间戳字段，与 _is_target_market 保持一致
                end_date_str = market.get("endDate") or market.get("end_date") or \
                              market.get("end_date_iso") or market.get("endDateIso") or ""
                expiry_timestamp = self._parse_expiry(end_date_str)
                
                # Note: Time window already checked in _is_target_market()
                # But we do an extra safety check here (defense in depth)
                time_to_expiry = expiry_timestamp - time.time()
                if time_to_expiry < 60:  # Less than 1 minute (safety margin)
                    logger.debug(
                        "rest_market_too_close_to_expiry",
                        condition_id=market.get("conditionId"),
                        tte=time_to_expiry
                    )
                    continue
                
                # Extract metrics
                # ⚠️ CRITICAL FIX: Safe type conversion - API may return string/None
                try:
                    volume_24h = float(market.get("volume24hr") or 0)
                except (ValueError, TypeError):
                    volume_24h = 0.0
                
                try:
                    liquidity = float(market.get("liquidityNum") or 0)
                except (ValueError, TypeError):
                    liquidity = 0.0
                
                try:
                    spread = float(market.get("spread") or 1.0)
                except (ValueError, TypeError):
                    spread = 1.0
                
                # Apply additional filters (beyond _is_target_market)
                # Note: liquidity already checked in _is_target_market
                
                if spread > 0.1:  # Max 10% spread
                    logger.debug(
                        "rest_market_spread_too_wide",
                        condition_id=market.get("conditionId"),
                        spread=spread
                    )
                    continue
                
                candidate = MarketCandidate(
                    market_id=market_id,
                    condition_id=condition_id,
                    token_ids=(token_ids[0], token_ids[1]),
                    neg_risk=neg_risk,
                    expiry_timestamp=expiry_timestamp,
                    question=question,
                    volume_24h=volume_24h,
                    liquidity=liquidity,
                    spread=spread,
                    strike_price=strike_price,
                    is_above_market=is_above_market,
                    is_up_or_down=is_up_or_down,  # ⭐ V7.2
                )
                
                candidates.append(candidate)
                
            except Exception as e:
                logger.error("rest_market_parse_error", error=str(e), market=market)
                continue
        
        # Update cache (thread-safe)
        async with self._cache_lock:
            for candidate in candidates:
                # Update or add to cache
                if candidate.condition_id in self.active_markets_cache:
                    # Update existing entry with fresh data
                    self.active_markets_cache[candidate.condition_id] = candidate
                else:
                    # New market discovered via REST
                    self.active_markets_cache[candidate.condition_id] = candidate
                    self._markets_discovered_via_rest += 1
                    
                    logger.info(
                        "rest_new_market_discovered",
                        condition_id=candidate.condition_id,
                        question=candidate.question[:80],
                    )
            
            # Remove expired markets
            current_time = time.time()
            expired_keys = [
                cid for cid, candidate in self.active_markets_cache.items()
                if candidate.expiry_timestamp > 0 and candidate.expiry_timestamp < current_time
            ]
            
            for key in expired_keys:
                del self.active_markets_cache[key]
                logger.info("market_expired", condition_id=key)
        
        # Update state
        self.state.candidates = candidates
    
    # ========== Utility Methods ==========
    
    def _parse_market_params(self, question: str) -> tuple[Optional[float], bool, bool]:
        """
        Parse strike price and direction from market question.
        
        Supports:
        - "$95,000", "$95000"
        - "95k"
        - "up or down" (returns None strike, but is_up_or_down=True)
        
        Returns:
            (strike_price, is_above_market, is_up_or_down)
        """
        q = question.lower()
        strike: Optional[float] = None
        is_up_or_down = False
        
        # ✅ V7.2: Detect "Up or Down" markets
        if "up or down" in q:
            is_up_or_down = True
            # Strike will be determined dynamically from opening price
            return (None, True, True)
        
        # Prefer standard "$95,000" format
        match_std = re.search(r"\$([0-9][0-9,]*)", question)
        if match_std:
            try:
                strike = float(match_std.group(1).replace(",", ""))
            except ValueError:
                strike = None
        
        # Fallback: "95k"
        if strike is None:
            match_k = re.search(r"([0-9]+(?:\.[0-9]+)?)\s*k\b", q)
            if match_k:
                try:
                    strike = float(match_k.group(1)) * 1000
                except ValueError:
                    strike = None
        
        if strike is None:
            # ✅ FIX: Reduced log level from WARNING to DEBUG
            # Strike parsing failure is expected for "Up or Down" binary markets
            # This is not an error, just means the market doesn't have a strike price
            logger.debug(
                "strike_parse_failed",
                question=question[:80],
            )
            return (None, True, is_up_or_down)
        
        is_below = any(kw in q for kw in ["below", "under", "lower", "less than", "<"])
        is_above = any(kw in q for kw in ["above", "higher", "over", "greater than", ">", "exceed"])
        
        is_above_market = True
        if is_below:
            is_above_market = False
        elif not is_above and not is_below:
            logger.warning(
                "direction_parse_ambiguous",
                question=question[:80],
            )
        
        return (strike, is_above_market, is_up_or_down)
    
    def _is_target_market(self, market: Dict[str, Any]) -> bool:
        """
        Ultimate market filter v3.0 - Time-based + Fail Fast optimization
        
        Strategy:
        1. Layer 1 (Fast): Keyword matching (nanoseconds) - Fail Fast
        2. Layer 2 (Slow): Time window validation (microseconds) - Only for candidates
        3. Layer 3 (Optional): Deep validation (liquidity, etc.)
        
        Args:
            market: Market dict from API (must contain at least 'question')
        
        Returns:
            True if market matches criteria (crypto + 15-minute window)
        """
        question = market.get("question", "").lower()
        description = market.get("description", "").lower()
        
        # ========== Layer 1: Fast Rejection (Nanosecond-level) ==========
        # Goal: Reject 90%+ of irrelevant markets at the earliest stage
        
        # Check 1: Must be cryptocurrency market
        crypto_kw = ["btc", "bitcoin", "eth", "ethereum", "sol", "solana"]
        has_crypto = any(kw in question for kw in crypto_kw) or \
                     any(kw in description for kw in crypto_kw)
        
        if not has_crypto:
            # ✅ Fail Fast: Immediate return, no CPU wasted on time parsing
            return False
        
        # Check 2: Exclude obvious non-price prediction markets
        exclude_kw = ["win", "lose", "score", "goal", "touchdown", "match", "election", "vote"]
        has_exclude = any(kw in question for kw in exclude_kw)
        
        if has_exclude:
            # ✅ Fail Fast: Sports/politics markets, immediately rejected
            return False
        
        # ========== Layer 2: Time Window Validation (Microsecond-level) ==========
        # Only markets that passed Layer 1 reach here (~10% of total)
        # Now do the expensive time parsing operation
        
        try:
            # Get end date field (different keys for different API sources)
            # ⚠️ 优先使用完整时间戳字段 (endDate/end_date)
            # endDateIso 只有日期没有时间，会导致解析错误
            end_date_str = market.get("endDate") or \
                          market.get("end_date") or \
                          market.get("end_date_iso") or \
                          market.get("endDateIso")
            
            if not end_date_str:
                # No timestamp field = invalid market
                logger.debug(
                    "market_no_timestamp",
                    market_id=market.get("id", "unknown"),
                    question=question[:50]
                )
                return False
            
            # Expensive operation: Time parsing (only for candidate markets)
            if dateutil:
                now = datetime.now(timezone.utc)
                end_date = dateutil.parser.isoparse(end_date_str)
                if end_date.tzinfo is None:
                    end_date = end_date.replace(tzinfo=timezone.utc)
            else:
                # Fallback: Use simple ISO parsing
                now = datetime.now(timezone.utc)
                end_date = datetime.fromisoformat(end_date_str.replace("Z", "+00:00"))
            
            # Calculate time window
            delta = end_date - now
            total_seconds = delta.total_seconds()
            
            # Time criteria: 0-20 minute window (15 minutes + 5 minute buffer)
            # 20 minutes = 1200 seconds
            is_short_term = 0 < total_seconds <= 1200
            # ✅ FIX W3: Increased from 30s to 60s for better protection in final moments
            is_active = total_seconds > 60  # Exclude last 60 seconds (garbage time)
            
            if not (is_short_term and is_active):
                logger.debug(
                    "market_wrong_timeframe",
                    market_id=market.get("id", "unknown"),
                    tte_seconds=total_seconds,
                    question=question[:50]
                )
                return False
            
            # ========== Layer 3 (Optional): Deep Validation ==========
            # If needed, add more strict filters here
            
            # Optional: Check liquidity (if available)
            # ⚠️ CRITICAL FIX: Safe type conversion - API may return string/None
            try:
                liquidity = float(market.get("liquidity") or market.get("liquidityNum") or 0)
            except (ValueError, TypeError):
                liquidity = 0.0
            
            if liquidity > 0 and liquidity < 1000:  # Less than $1000
                logger.debug(
                    "market_low_liquidity",
                    market_id=market.get("id", "unknown"),
                    liquidity=liquidity
                )
                return False
            
            # All checks passed
            logger.info(
                "market_accepted",
                market_id=market.get("id", "unknown"),
                question=question[:50],
                tte_seconds=int(total_seconds),
                liquidity=liquidity if liquidity > 0 else "unknown"
            )
            return True
            
        except (ValueError, TypeError, AttributeError) as e:
            # Time parsing failed - fallback to keyword matching
            logger.warning(
                "market_time_parse_error",
                error=str(e),
                market_id=market.get("id", "unknown"),
                end_date_str=end_date_str
            )
            
            # Fallback: Use keyword matching for time window
            time_kw = ["15m", "15 minute", "15-minute", "micro"]
            has_time_keyword = any(kw in question for kw in time_kw)
            return has_time_keyword
        
        except Exception as e:
            # Unknown error
            logger.error(
                "market_filter_error",
                error=str(e),
                market_id=market.get("id", "unknown")
            )
            return False
    
    def _is_btc_market(self, question: str) -> bool:
        """
        [DEPRECATED] Legacy BTC-only filter. 
        Kept for backward compatibility, but prefer _is_target_market().
        """
        question_lower = question.lower()
        return "btc" in question_lower or "bitcoin" in question_lower
    
    def _parse_expiry(self, end_date_iso: str) -> int:
        """Parse ISO date string to Unix timestamp."""
        if not end_date_iso:
            return 0
        
        try:
            from datetime import datetime
            dt = datetime.fromisoformat(end_date_iso.replace("Z", "+00:00"))
            return int(dt.timestamp())
        except Exception as e:
            logger.debug("date_parse_error", date=end_date_iso[:20], error=str(e)[:50])
            return 0
    
    def _check_rotation(self) -> None:
        """Check if market rotation is needed."""
        if not self.state.current_market:
            # Select initial market
            candidates = list(self.active_markets_cache.values())
            if candidates:
                # Sort by liquidity * volume
                candidates.sort(
                    key=lambda x: x.liquidity * x.volume_24h,
                    reverse=True,
                )
                
                self.state.current_market = candidates[0].to_metadata()
                
                if self._on_market_change:
                    self._on_market_change(self.state.current_market)
                
                logger.info(
                    "market_selected",
                    condition_id=self.state.current_market.condition_id,
                    question=self.state.current_market.question[:80],
                )
            return
        
        # Check if current market is expiring soon
        time_to_expiry = self.state.current_market.expiry_timestamp - time.time()
        
        if time_to_expiry < self._pre_expiry_rotation:
            if not self.state.rotation_pending:
                self.state.rotation_pending = True
                
                if self._on_rotation_warning:
                    self._on_rotation_warning(
                        self.state.current_market,
                        int(time_to_expiry),
                    )
                
                logger.warning(
                    "market_rotation_pending",
                    condition_id=self.state.current_market.condition_id,
                    time_to_expiry=int(time_to_expiry),
                )
            
            # ✅ FIX P0-16: Actually switch to new market when expiring
            # Find next best market (exclude current one)
            candidates = [
                m for m in self.active_markets_cache.values()
                if m.condition_id != self.state.current_market.condition_id
            ]
            
            if candidates:
                # Sort by liquidity * volume
                candidates.sort(
                    key=lambda x: x.liquidity * x.volume_24h,
                    reverse=True,
                )
                
                old_market_id = self.state.current_market.market_id
                self.state.current_market = candidates[0].to_metadata()
                self.state.rotation_pending = False
                
                if self._on_market_change:
                    self._on_market_change(self.state.current_market)
                
                logger.info(
                    "market_rotated",
                    old_market=old_market_id[:20],
                    new_market=self.state.current_market.market_id[:20],
                    new_time_to_expiry=self.state.current_market.time_to_expiry(),
                )
            else:
                logger.warning(
                    "no_alternative_market_found",
                    current_market=self.state.current_market.market_id[:20],
                )
    
    # ========== Public API (Backward Compatibility) ==========
    
    async def get_markets(self) -> List[MarketCandidate]:
        """
        Get active markets from cache (backward compatible method).
        This is a non-blocking memory read (<0.1ms).
        """
        async with self._cache_lock:
            markets = list(self.active_markets_cache.values())
        
        # Log cache stats periodically (every 10th call)
        self.state.poll_count += 1
        if self.state.poll_count % 10 == 0:
            logger.info(
                "cache_stats",
                cache_size=len(markets),
                ws_events=self._ws_events_received,
                ws_reconnects=self._ws_reconnect_count,
                markets_via_ws=self._markets_discovered_via_ws,
                markets_via_rest=self._markets_discovered_via_rest,
            )
        
        return markets
    
    def get_current_market(self) -> Optional[MarketMetadata]:
        """Get current active market."""
        return self.state.current_market
    
    def get_cache_stats(self) -> Dict[str, Any]:
        """Get cache statistics."""
        return {
            "cache_size": len(self.active_markets_cache),
            "ws_events_received": self._ws_events_received,
            "ws_reconnect_count": self._ws_reconnect_count,
            "markets_via_ws": self._markets_discovered_via_ws,
            "markets_via_rest": self._markets_discovered_via_rest,
            "last_poll_time": self.state.last_poll_time,
            "poll_count": self.state.poll_count,
        }


# Backward compatibility: Keep Navigator as alias
Navigator = TurboNavigator
