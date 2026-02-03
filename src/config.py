"""
Iron Dome V6.6 - Configuration Module
Text-12 Compliant Edition

Centralized configuration with Pydantic validation.
Auto-derives L2 keys from L1 private key.
"""

from __future__ import annotations

import os
import time
from dataclasses import dataclass, field
from enum import Enum, auto
from functools import cached_property
from typing import Optional

from dotenv import load_dotenv
from eth_account import Account
from eth_account.messages import encode_defunct
from pydantic import Field, field_validator
from pydantic_settings import BaseSettings

# Load environment variables
load_dotenv()


class OperationMode(Enum):
    """Guard operation modes based on latency."""
    NORMAL = auto()      # <= 50ms latency
    DEFENSIVE = auto()   # 50-200ms latency
    HALTED = auto()      # > 200ms latency (critical)


class MarketType(Enum):
    """Market type for routing decisions."""
    STANDARD = auto()    # Standard CTF Exchange
    NEGRISK = auto()     # NegRisk Adapter required


@dataclass(frozen=True)
class ContractAddresses:
    """Polygon PoS contract addresses."""
    ctf_exchange: str = "0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E"
    negrisk_adapter: str = "0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296"
    usdc: str = "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174"
    conditional_tokens: str = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045"


@dataclass
class LatencyThresholds:
    """Latency thresholds for adaptive defense (milliseconds)."""
    critical_ms: int = 200   # HALT above this
    defensive_ms: int = 50   # Widen spreads above this
    
    def get_mode(self, latency_ms: float) -> OperationMode:
        """Determine operation mode based on current latency."""
        if latency_ms > self.critical_ms:
            return OperationMode.HALTED
        elif latency_ms > self.defensive_ms:
            return OperationMode.DEFENSIVE
        return OperationMode.NORMAL


@dataclass
class RateLimitConfig:
    """Token bucket rate limiter configuration."""
    max_tokens: int = 100
    refill_rate: float = 10.0  # tokens per second
    cancel_all_reserve: int = 50  # reserved for emergency cancels
    
    # Runtime state
    tokens: float = field(default=100.0, repr=False)
    last_refill: float = field(default_factory=time.time, repr=False)
    
    def acquire(self, count: int = 1, is_cancel_all: bool = False) -> bool:
        """
        Attempt to acquire tokens from the bucket.
        Returns True if successful, False if rate limited.
        """
        self._refill()
        
        # Cancel all operations can use reserved tokens
        available = self.tokens if is_cancel_all else max(0, self.tokens - self.cancel_all_reserve)
        
        if available >= count:
            self.tokens -= count
            return True
        return False
    
    def _refill(self) -> None:
        """Refill tokens based on elapsed time."""
        now = time.time()
        elapsed = now - self.last_refill
        self.tokens = min(self.max_tokens, self.tokens + elapsed * self.refill_rate)
        self.last_refill = now


@dataclass
class RiskParameters:
    """Risk management parameters."""
    max_position_size: float = 10000.0
    max_drawdown_percent: float = 5.0
    
    # Gamma rule parameters
    gamma_exit_time_seconds: int = 180  # 3 minutes
    gamma_exit_prob_low: float = 0.4
    gamma_exit_prob_high: float = 0.6


@dataclass
class PricingParameters:
    """Pricing engine parameters."""
    base_spread_bps: int = 50
    inventory_skew_factor: float = 0.001
    maker_rebate_bps: int = 5
    
    @property
    def base_spread(self) -> float:
        """Base spread as decimal."""
        return self.base_spread_bps / 10000.0
    
    @property
    def maker_rebate(self) -> float:
        """Maker rebate as decimal."""
        return self.maker_rebate_bps / 10000.0


@dataclass
class InventoryManagerParameters:
    """
    Inventory Manager parameters (Module 6).
    
    自动库存管理配置：
    - 启动时确保库存
    - 运行中平衡库存
    - 结算后赎回Token
    """
    # 启用/禁用
    enabled: bool = True
    
    # 启动时最小库存（USDC）
    initial_inventory_usd: float = 5000.0
    
    # 运行中最小库存（每边）
    min_inventory_per_side: float = 1000.0
    
    # Rebalance阈值（失衡百分比）
    rebalance_threshold_percent: float = 30.0
    
    # 检查间隔（秒）
    check_interval_seconds: int = 300  # 5分钟
    
    # 自动操作开关
    auto_refill_enabled: bool = True
    auto_rebalance_enabled: bool = True
    auto_redeem_enabled: bool = True
    
    # Gas价格倍数
    gas_price_multiplier: float = 1.2


class Settings(BaseSettings):
    """
    Main configuration settings.
    Loads from environment variables with validation.
    """
    
    # === Authentication ===
    private_key: str = Field(..., alias="PRIVATE_KEY")
    proxy_address: str = Field(..., alias="PROXY_ADDRESS")  # Funder/Proxy address for L2 operations
    
    # === WebSocket URLs (GodsEye 2.0 - Multi-Venue) ===
    
    # Coinbase Pro (UMA Anchor, 40% weight)
    coinbase_ws_url: str = Field(
        default="wss://ws-feed.exchange.coinbase.com",
        alias="COINBASE_WS_URL"
    )
    coinbase_product_id: str = Field(
        default="BTC-USD",
        alias="COINBASE_PRODUCT_ID"
    )
    
    # Binance Spot (Speed Scout, 30% weight)
    binance_ws_url: str = Field(
        default="wss://stream.binance.com:9443/ws",
        alias="BINANCE_WS_URL"
    )
    binance_stream: str = Field(
        default="btcusdt@ticker",
        alias="BINANCE_STREAM"
    )
    
    # Bitstamp Spot (Backup, 15% weight)
    bitstamp_ws_url: str = Field(
        default="wss://ws.bitstamp.net",
        alias="BITSTAMP_WS_URL"
    )
    bitstamp_rest_url: str = Field(
        default="https://www.bitstamp.net/api/v2",
        alias="BITSTAMP_REST_URL"
    )
    bitstamp_channel: str = Field(
        default="diff_order_book_btcusd",
        alias="BITSTAMP_CHANNEL"
    )
    
    # === API URLs ===
    gamma_api_url: str = Field(
        default="https://gamma-api.polymarket.com",
        alias="GAMMA_API_URL"
    )
    clob_api_url: str = Field(
        default="https://clob.polymarket.com",
        alias="CLOB_API_URL"
    )
    polygon_rpc_url: str = Field(
        default="https://polygon-rpc.com",
        alias="POLYGON_RPC_URL"
    )
    
    # === CLOB API Credentials (Optional - auto-derived if not provided) ===
    # These are optional. If not provided, credentials will be auto-derived
    # from private_key using create_or_derive_api_creds()
    clob_api_key: Optional[str] = Field(default=None, alias="CLOB_API_KEY")
    clob_api_secret: Optional[str] = Field(default=None, alias="CLOB_API_SECRET")
    clob_api_passphrase: Optional[str] = Field(default=None, alias="CLOB_API_PASSPHRASE")
    
    # === Rate Limiting ===
    rate_limit_tokens: int = Field(default=100, alias="RATE_LIMIT_TOKENS")
    rate_limit_refill_rate: float = Field(default=10.0, alias="RATE_LIMIT_REFILL_RATE")
    cancel_all_reserve: int = Field(default=50, alias="CANCEL_ALL_RESERVE")
    
    # === Risk Parameters ===
    max_position_size: float = Field(default=10000.0, alias="MAX_POSITION_SIZE")
    max_drawdown_percent: float = Field(default=5.0, alias="MAX_DRAWDOWN_PERCENT")
    # ✅ FIX W2: Reduced from 180s to 120s for 15-minute markets (higher volatility near expiry)
    gamma_exit_time_seconds: int = Field(default=120, alias="GAMMA_EXIT_TIME_SECONDS")
    gamma_exit_prob_low: float = Field(default=0.4, alias="GAMMA_EXIT_PROB_LOW")
    gamma_exit_prob_high: float = Field(default=0.6, alias="GAMMA_EXIT_PROB_HIGH")
    
    # === Latency Thresholds ===
    latency_critical_ms: int = Field(default=200, alias="LATENCY_CRITICAL_MS")
    latency_defensive_ms: int = Field(default=50, alias="LATENCY_DEFENSIVE_MS")
    
    # === Velocity Guard ===
    velocity_threshold: float = Field(default=150.0, alias="VELOCITY_THRESHOLD")
    
    # === Circuit Breaker (V6.8) ===
    breaker_max_daily_loss: float = Field(default=100.0, alias="BREAKER_MAX_DAILY_LOSS")
    breaker_max_position: float = Field(default=2000.0, alias="BREAKER_MAX_POSITION")
    breaker_losing_streak: int = Field(default=10, alias="BREAKER_LOSING_STREAK")
    breaker_max_trades_per_minute: int = Field(default=100, alias="BREAKER_MAX_TRADES_PER_MINUTE")
    breaker_api_error_rate: float = Field(default=0.10, alias="BREAKER_API_ERROR_RATE")
    breaker_max_drawdown_percent: float = Field(default=20.0, alias="BREAKER_MAX_DRAWDOWN_PERCENT")
    breaker_cooldown_duration: int = Field(default=3600, alias="BREAKER_COOLDOWN_DURATION")
    
    # === Pricing Parameters ===
    base_spread_bps: int = Field(default=50, alias="BASE_SPREAD_BPS")
    inventory_skew_factor: float = Field(default=0.001, alias="INVENTORY_SKEW_FACTOR")
    # ✅ FIX P0-3: Adjusted from 30 to 20 bps to match official rebate rate (20% of taker fees)
    maker_rebate_bps: int = Field(default=20, alias="MAKER_REBATE_BPS")
    
    # === Market Discovery ===
    market_poll_interval: int = Field(default=10, alias="MARKET_POLL_INTERVAL_SECONDS")
    pre_expiry_rotation: int = Field(default=300, alias="PRE_EXPIRY_ROTATION_SECONDS")
    
    # === Dynamic Tick ===
    tick_idle_ms: int = Field(default=100, alias="TICK_IDLE_MS")
    tick_active_ms: int = Field(default=10, alias="TICK_ACTIVE_MS")
    tick_vol_threshold_pct: float = Field(default=0.05, alias="TICK_VOL_THRESHOLD_PCT")
    
    # === Gamma Spread Control ===
    gamma_spread_multiplier: float = Field(default=2.0, alias="GAMMA_SPREAD_MULTIPLIER")
    
    # === Inventory Rebalance ===
    rebalance_merge_min_size: float = Field(default=50.0, alias="REBALANCE_MERGE_MIN_SIZE")
    rebalance_split_min_collateral: float = Field(default=500.0, alias="REBALANCE_SPLIT_MIN_COLLATERAL")
    rebalance_split_size: float = Field(default=100.0, alias="REBALANCE_SPLIT_SIZE")
    rebalance_cooldown_seconds: int = Field(default=60, alias="REBALANCE_COOLDOWN_SECONDS")
    
    # === Telegram ===
    telegram_bot_token: Optional[str] = Field(default=None, alias="TELEGRAM_BOT_TOKEN")
    telegram_chat_id: Optional[str] = Field(default=None, alias="TELEGRAM_CHAT_ID")
    
    # === Tick Recorder (V7.0 Phase 3.1) ===
    tick_recorder_enabled: bool = Field(default=True, alias="TICK_RECORDER_ENABLED")
    tick_recorder_data_dir: str = Field(default="data/ticks", alias="TICK_RECORDER_DATA_DIR")
    tick_recorder_batch_size: int = Field(default=100, alias="TICK_RECORDER_BATCH_SIZE")
    tick_recorder_flush_interval: float = Field(default=1.0, alias="TICK_RECORDER_FLUSH_INTERVAL")
    tick_recorder_compression_level: int = Field(default=6, alias="TICK_RECORDER_COMPRESSION_LEVEL")
    
    # === Queue Tracker (V7.0 Phase 3.2A) ===
    queue_tracker_enabled: bool = Field(default=True, alias="QUEUE_TRACKER_ENABLED")
    queue_tracker_check_interval: float = Field(default=5.0, alias="QUEUE_TRACKER_CHECK_INTERVAL")
    
    # === Inventory Manager (V7.1 Phase 3.3) ===
    inventory_manager_enabled: bool = Field(default=True, alias="INVENTORY_MANAGER_ENABLED")
    inventory_initial_usd: float = Field(default=5000.0, alias="INVENTORY_INITIAL_USD")
    inventory_min_per_side: float = Field(default=1000.0, alias="INVENTORY_MIN_PER_SIDE")
    inventory_rebalance_threshold_pct: float = Field(default=30.0, alias="INVENTORY_REBALANCE_THRESHOLD_PCT")
    inventory_check_interval: int = Field(default=300, alias="INVENTORY_CHECK_INTERVAL")
    inventory_auto_refill: bool = Field(default=True, alias="INVENTORY_AUTO_REFILL")
    inventory_auto_rebalance: bool = Field(default=True, alias="INVENTORY_AUTO_REBALANCE")
    inventory_auto_redeem: bool = Field(default=True, alias="INVENTORY_AUTO_REDEEM")
    inventory_gas_multiplier: float = Field(default=1.2, alias="INVENTORY_GAS_MULTIPLIER")
    
    # === Logging ===
    log_level: str = Field(default="INFO", alias="LOG_LEVEL")
    enable_profiling: bool = Field(default=False, alias="ENABLE_PROFILING")
    log_sample_every_n: int = Field(default=10, alias="LOG_SAMPLE_EVERY_N")
    
    # === API Timeouts ===
    api_timeout_seconds: float = Field(default=2.0, alias="API_TIMEOUT_SECONDS")
    
    @field_validator("private_key")
    @classmethod
    def validate_private_key(cls, v: str) -> str:
        """
        Validate private key format and validity.
        
        Checks:
        1. Format: 0x prefix + 64 hex characters
        2. Valid hexadecimal string
        3. Can generate valid Ethereum account
        """
        # Ensure 0x prefix
        if not v.startswith("0x"):
            v = f"0x{v}"
        
        # Check length
        if len(v) != 66:
            raise ValueError("Private key must be 32 bytes (64 hex chars + 0x prefix)")
        
        # Validate hexadecimal (only 0-9, a-f, A-F after 0x)
        hex_part = v[2:]
        try:
            int(hex_part, 16)
        except ValueError:
            raise ValueError(
                f"Private key must be valid hexadecimal. "
                f"Invalid characters found in: {v[:10]}...{v[-4:]}"
            )
        
        # Verify it can generate a valid account
        try:
            from eth_account import Account
            account = Account.from_key(v)
            # Successfully created account, key is valid
            if not account.address:
                raise ValueError("Private key generated invalid account address")
        except Exception as e:
            raise ValueError(
                f"Private key validation failed: {str(e)}. "
                f"The key may be invalid or corrupted."
            )
        
        return v
    
    @cached_property
    def account(self) -> Account:
        """Get eth-account Account instance."""
        return Account.from_key(self.private_key)
    
    @cached_property
    def address(self) -> str:
        """Get wallet address."""
        return self.account.address
    
    @cached_property
    def l2_credentials(self) -> dict:
        """
        Auto-derive L2 credentials for Polymarket.
        Signs the CLOB API key derivation message.
        """
        # Standard Polymarket L2 key derivation
        timestamp = int(time.time() * 1000)
        nonce = 0
        
        # Message format for L2 key derivation
        message = f"I'm signing my one-time nonce: {nonce}"
        
        # Sign the message
        msg_hash = encode_defunct(text=message)
        signed = self.account.sign_message(msg_hash)
        
        return {
            "address": self.address,
            "signature": signed.signature.hex(),
            "timestamp": timestamp,
            "nonce": nonce
        }
    
    @cached_property
    def contracts(self) -> ContractAddresses:
        """Get contract addresses."""
        return ContractAddresses()
    
    @cached_property
    def latency_thresholds(self) -> LatencyThresholds:
        """Get latency threshold configuration."""
        return LatencyThresholds(
            critical_ms=self.latency_critical_ms,
            defensive_ms=self.latency_defensive_ms
        )
    
    @cached_property
    def rate_limiter(self) -> RateLimitConfig:
        """Get rate limiter configuration."""
        return RateLimitConfig(
            max_tokens=self.rate_limit_tokens,
            refill_rate=self.rate_limit_refill_rate,
            cancel_all_reserve=self.cancel_all_reserve
        )
    
    @cached_property
    def risk_params(self) -> RiskParameters:
        """Get risk parameters."""
        return RiskParameters(
            max_position_size=self.max_position_size,
            max_drawdown_percent=self.max_drawdown_percent,
            gamma_exit_time_seconds=self.gamma_exit_time_seconds,
            gamma_exit_prob_low=self.gamma_exit_prob_low,
            gamma_exit_prob_high=self.gamma_exit_prob_high
        )
    
    @cached_property
    def pricing_params(self) -> PricingParameters:
        """Get pricing parameters."""
        return PricingParameters(
            base_spread_bps=self.base_spread_bps,
            inventory_skew_factor=self.inventory_skew_factor,
            maker_rebate_bps=self.maker_rebate_bps
        )
    
    @cached_property
    def inventory_params(self) -> InventoryManagerParameters:
        """Get inventory manager parameters."""
        return InventoryManagerParameters(
            enabled=self.inventory_manager_enabled,
            initial_inventory_usd=self.inventory_initial_usd,
            min_inventory_per_side=self.inventory_min_per_side,
            rebalance_threshold_percent=self.inventory_rebalance_threshold_pct,
            check_interval_seconds=self.inventory_check_interval,
            auto_refill_enabled=self.inventory_auto_refill,
            auto_rebalance_enabled=self.inventory_auto_rebalance,
            auto_redeem_enabled=self.inventory_auto_redeem,
            gas_price_multiplier=self.inventory_gas_multiplier
        )
    
    model_config = {
        "env_file": ".env",
        "env_file_encoding": "utf-8",
        "extra": "ignore",
        "populate_by_name": True,  # Allow both alias and field name
    }


# Global configuration instance
_settings: Optional[Settings] = None


def get_settings() -> Settings:
    """Get or create the global settings instance."""
    global _settings
    if _settings is None:
        _settings = Settings()
    return _settings


def get_router_address(is_negrisk: bool) -> str:
    """
    Get the correct contract address for routing.
    
    Args:
        is_negrisk: True if market uses NegRisk adapter
        
    Returns:
        Contract address string
    """
    contracts = ContractAddresses()
    return contracts.negrisk_adapter if is_negrisk else contracts.ctf_exchange


# Type aliases for clarity
TokenId = str
ConditionId = str
MarketId = str


@dataclass
class MarketMetadata:
    """Market metadata from Gamma API."""
    market_id: MarketId
    condition_id: ConditionId
    token_ids: tuple[TokenId, TokenId]  # (YES, NO)
    neg_risk: bool
    expiry_timestamp: int
    question: str
    strike_price: Optional[float] = None
    is_above_market: bool = True
    closed: bool = False  # True if market is resolved/closed
    is_up_or_down: bool = False  # ⭐ True if this is an "Up or Down" market
    liquidity: float = 0.0  # ✅ V7.2: Market liquidity in USD (for dynamic slippage)
    
    @property
    def router_address(self) -> str:
        """Get the correct router address for this market."""
        return get_router_address(self.neg_risk)
    
    @property
    def market_type(self) -> MarketType:
        """Get market type enum."""
        return MarketType.NEGRISK if self.neg_risk else MarketType.STANDARD
    
    def time_to_expiry(self) -> float:
        """Get seconds until expiry."""
        return max(0, self.expiry_timestamp - time.time())


# Export key classes and functions
__all__ = [
    "Settings",
    "get_settings",
    "get_router_address",
    "OperationMode",
    "MarketType",
    "MarketMetadata",
    "ContractAddresses",
    "LatencyThresholds",
    "RateLimitConfig",
    "RiskParameters",
    "PricingParameters",
    "TokenId",
    "ConditionId",
    "MarketId",
]
