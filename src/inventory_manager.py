"""
Iron Dome V7.1 - Module 6: Inventory Manager
自动库存管理（Critical功能实现）

职责：
1. 启动时：确保有足够的YES+NO库存（Split USDC）
2. 运行中：监控库存平衡，失衡时Rebalance（Merge+Split）
3. 结算后：自动赎回获胜Token（Redeem）

合约交互：
- Standard市场：CTF Exchange (0x4bFb...)
- NegRisk市场：NegRisk Adapter (0xd91E...)

官方参考：
- https://docs.polymarket.com/developers/market-makers/inventory
- https://docs.polymarket.com/developers/CTF/split
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import Optional, Dict, Any, Tuple

import structlog
from web3 import Web3
from eth_account import Account
from eth_account.signers.local import LocalAccount

from .config import get_settings, ContractAddresses, MarketMetadata

logger = structlog.get_logger(__name__)


# ============================================================================
# Inventory Status
# ============================================================================

class InventoryStatus(Enum):
    """库存状态"""
    SUFFICIENT = auto()      # 库存充足
    LOW = auto()            # 库存偏低（需要补充）
    IMBALANCED = auto()     # 库存失衡（需要Rebalance）
    CRITICAL = auto()       # 库存严重不足（需要紧急Split）


@dataclass
class InventoryState:
    """库存状态"""
    # Token余额
    yes_balance: float = 0.0
    no_balance: float = 0.0
    usdc_balance: float = 0.0
    
    # 最小库存
    min_balance: float = 0.0
    
    # 统计
    split_count: int = 0
    merge_count: int = 0
    redeem_count: int = 0
    
    last_check_time: float = 0.0
    last_rebalance_time: float = 0.0
    
    # 操作历史
    split_history: list[float] = field(default_factory=list)
    merge_history: list[float] = field(default_factory=list)
    redeem_history: list[float] = field(default_factory=list)


# ============================================================================
# CTF Contract ABIs（精简版）
# ============================================================================

# Split Position ABI（从USDC分割为YES+NO）
SPLIT_POSITION_ABI = [{
    "inputs": [
        {"name": "collateralToken", "type": "address"},
        {"name": "parentCollectionId", "type": "bytes32"},
        {"name": "conditionId", "type": "bytes32"},
        {"name": "partition", "type": "uint256[]"},
        {"name": "amount", "type": "uint256"}
    ],
    "name": "splitPosition",
    "outputs": [],
    "stateMutability": "nonpayable",
    "type": "function"
}]

# Merge Positions ABI（从YES+NO合并为USDC）
MERGE_POSITIONS_ABI = [{
    "inputs": [
        {"name": "collateralToken", "type": "address"},
        {"name": "parentCollectionId", "type": "bytes32"},
        {"name": "conditionId", "type": "bytes32"},
        {"name": "partition", "type": "uint256[]"},
        {"name": "amount", "type": "uint256"}
    ],
    "name": "mergePositions",
    "outputs": [],
    "stateMutability": "nonpayable",
    "type": "function"
}]

# Redeem Positions ABI（赎回获胜Token）
REDEEM_POSITIONS_ABI = [{
    "inputs": [
        {"name": "collateralToken", "type": "address"},
        {"name": "parentCollectionId", "type": "bytes32"},
        {"name": "conditionId", "type": "bytes32"},
        {"name": "indexSets", "type": "uint256[]"}
    ],
    "name": "redeemPositions",
    "outputs": [],
    "stateMutability": "nonpayable",
    "type": "function"
}]

# ERC20 Balance ABI
BALANCE_OF_ABI = [{
    "constant": True,
    "inputs": [{"name": "_owner", "type": "address"}],
    "name": "balanceOf",
    "outputs": [{"name": "balance", "type": "uint256"}],
    "type": "function"
}]

# ERC20 Approve ABI
APPROVE_ABI = [{
    "constant": False,
    "inputs": [
        {"name": "_spender", "type": "address"},
        {"name": "_value", "type": "uint256"}
    ],
    "name": "approve",
    "outputs": [{"name": "", "type": "bool"}],
    "type": "function"
}]


# ============================================================================
# Inventory Manager Configuration
# ============================================================================

@dataclass
class InventoryManagerConfig:
    """库存管理配置"""
    # 启动时最小库存（USDC单位）
    initial_inventory_usd: float = 5000.0
    
    # 运行中最小库存（每边）
    min_inventory_per_side: float = 1000.0
    
    # Rebalance阈值（失衡百分比）
    rebalance_threshold_percent: float = 30.0  # 30%失衡触发
    
    # 检查间隔
    check_interval_seconds: int = 300  # 每5分钟检查一次
    
    # 自动补充库存
    auto_refill_enabled: bool = True
    
    # 自动Rebalance
    auto_rebalance_enabled: bool = True
    
    # 自动Redeem
    auto_redeem_enabled: bool = True
    
    # Gas价格倍数（加速确认）
    gas_price_multiplier: float = 1.2


# ============================================================================
# Inventory Manager
# ============================================================================

class InventoryManager:
    """
    Module 6: 自动库存管理器
    
    核心功能：
    1. ensure_inventory() - 确保有足够库存
    2. check_and_rebalance() - 检查并平衡库存
    3. redeem_on_resolution() - 市场结算后赎回
    """
    
    def __init__(
        self,
        config: Optional[InventoryManagerConfig] = None,
        enabled: bool = True,
    ):
        """
        初始化库存管理器
        
        Args:
            config: 配置参数
            enabled: 是否启用
        """
        self.config = config or InventoryManagerConfig()
        self.enabled = enabled
        self.state = InventoryState(min_balance=self.config.min_inventory_per_side)
        
        # 加载设置
        self.settings = get_settings()
        self.contracts = ContractAddresses()
        
        # ✅ V7 FIX: 延迟初始化Web3，避免在__init__中阻塞或崩溃
        self.w3 = None
        self.account: Optional[LocalAccount] = None
        self.proxy_address = self.settings.proxy_address
        
        # 合约实例
        self._ctf_contract = None
        self._usdc_contract = None
        
        # 当前市场
        self._current_market: Optional[MarketMetadata] = None
        
        # ✅ V7 FIX: 初始化标志（在start()中完成实际初始化）
        self._initialized = False
        
        logger.info(
            "inventory_manager_created",
            enabled=self.enabled,
            initial_inventory=self.config.initial_inventory_usd,
            min_per_side=self.config.min_inventory_per_side,
            rebalance_threshold=f"{self.config.rebalance_threshold_percent}%",
            check_interval=f"{self.config.check_interval_seconds}s",
            note="web3_and_account_will_be_initialized_in_start()"
        )
    
    async def start(self) -> None:
        """
        Start the inventory manager.
        
        ✅ V7 FIX: 在这里进行实际的Web3和账户初始化，避免在__init__中崩溃
        """
        if not self.enabled:
            logger.info("inventory_manager_start_skipped", reason="disabled")
            return
        
        # ✅ V7 FIX: 延迟初始化Web3和账户（带错误处理）
        if not self._initialized:
            try:
                # 初始化Web3（Polygon）
                self.w3 = Web3(Web3.HTTPProvider(self.settings.polygon_rpc_url))
                
                # 加载账户
                self.account = Account.from_key(self.settings.private_key)
                
                # 标记已初始化
                self._initialized = True
                
                logger.info(
                    "inventory_manager_web3_initialized",
                    rpc_url=self.settings.polygon_rpc_url[:50],
                    account=self.account.address[:10],
                    proxy=self.proxy_address[:10],
                )
            except Exception as e:
                logger.error(
                    "inventory_manager_initialization_failed",
                    error=str(e)[:200],
                    error_type=type(e).__name__,
                    action="disabling_inventory_manager"
                )
                # 禁用inventory manager，但不要崩溃整个bot
                self.enabled = False
                return
        
        # Verify Web3 connection
        try:
            is_connected = self.w3.is_connected()
            logger.info(
                "inventory_manager_started",
                web3_connected=is_connected,
                account=self.account.address[:10],
            )
        except Exception as e:
            logger.warning(
                "inventory_manager_start_web3_check_failed",
                error=str(e)[:100],
                action="continue_anyway"
            )
    
    async def stop(self) -> None:
        """
        Stop the inventory manager.
        
        Called during bot shutdown. Placeholder for cleanup tasks.
        """
        if not self.enabled:
            return
        
        logger.info("inventory_manager_stopped")
    
    def set_market(self, market: MarketMetadata) -> None:
        """设置当前市场"""
        self._current_market = market
        logger.info(
            "inventory_market_set",
            market_id=market.market_id[:8],
            neg_risk=market.neg_risk,
        )
    
    # ========================================================================
    # Public API
    # ========================================================================
    
    async def ensure_inventory(
        self,
        market: MarketMetadata,
        required_size: float,
    ) -> bool:
        """
        确保有足够的YES和NO库存
        
        启动时调用，确保可以开始报价
        
        Args:
            market: 市场元数据
            required_size: 需要的库存量（USDC）
            
        Returns:
            True if ready, False if failed
        """
        if not self.enabled:
            logger.warning("inventory_manager_disabled")
            return True  # 禁用时假设用户已手动准备
        
        # ✅ V7 FIX: 检查是否已初始化
        if not self._initialized or self.w3 is None or self.account is None:
            logger.warning(
                "inventory_manager_not_initialized",
                action="skipping_ensure_inventory"
            )
            return True  # 假设用户已手动准备
        
        self.set_market(market)
        
        # 获取当前余额
        yes_balance, no_balance, usdc_balance = await self._get_balances(market)
        
        self.state.yes_balance = yes_balance
        self.state.no_balance = no_balance
        self.state.usdc_balance = usdc_balance
        self.state.last_check_time = time.time()
        
        min_balance = min(yes_balance, no_balance)
        
        logger.info(
            "inventory_check_startup",
            yes_balance=f"{yes_balance:.2f}",
            no_balance=f"{no_balance:.2f}",
            usdc_balance=f"{usdc_balance:.2f}",
            required=f"{required_size:.2f}",
            min_balance=f"{min_balance:.2f}",
        )
        
        # 检查是否需要Split
        if min_balance < required_size:
            needed = required_size - min_balance
            logger.info(
                "inventory_low_need_split",
                needed=f"{needed:.2f}",
                usdc_available=f"{usdc_balance:.2f}",
            )
            
            if usdc_balance < needed:
                logger.error(
                    "insufficient_usdc_balance",
                    needed=f"{needed:.2f}",
                    available=f"{usdc_balance:.2f}",
                    deficit=f"{needed - usdc_balance:.2f}",
                )
                return False
            
            # Split USDC → YES+NO
            success = await self._split_position(market, needed)
            if not success:
                logger.error("split_position_failed")
                return False
            
            logger.info(
                "inventory_split_success",
                amount=f"{needed:.2f}",
                new_yes_balance=f"{yes_balance + needed:.2f}",
                new_no_balance=f"{no_balance + needed:.2f}",
            )
        
        logger.info("inventory_ready", status="SUFFICIENT")
        return True
    
    async def check_and_rebalance(self) -> None:
        """
        检查库存平衡，失衡时自动Rebalance
        
        运行中周期性调用（每5分钟）
        """
        if not self.enabled or not self.config.auto_rebalance_enabled:
            return
        
        # ✅ V7 FIX: 检查是否已初始化
        if not self._initialized or self.w3 is None or self.account is None:
            return
        
        if not self._current_market:
            logger.warning("no_current_market_for_rebalance")
            return
        
        now = time.time()
        if now - self.state.last_check_time < self.config.check_interval_seconds:
            return  # 未到检查时间
        
        # 获取当前余额
        yes_balance, no_balance, usdc_balance = await self._get_balances(
            self._current_market
        )
        
        self.state.yes_balance = yes_balance
        self.state.no_balance = no_balance
        self.state.usdc_balance = usdc_balance
        self.state.last_check_time = now
        
        # 计算失衡程度
        total = yes_balance + no_balance
        if total < 1.0:
            logger.warning("inventory_too_low", total=f"{total:.2f}")
            return
        
        imbalance_pct = abs(yes_balance - no_balance) / total * 100.0
        
        status = self._get_inventory_status(yes_balance, no_balance)
        
        logger.info(
            "inventory_check",
            yes_balance=f"{yes_balance:.2f}",
            no_balance=f"{no_balance:.2f}",
            imbalance_pct=f"{imbalance_pct:.1f}%",
            status=status.name,
        )
        
        # 检查是否需要Rebalance
        if imbalance_pct > self.config.rebalance_threshold_percent:
            logger.info(
                "inventory_imbalanced_rebalancing",
                imbalance=f"{imbalance_pct:.1f}%",
                threshold=f"{self.config.rebalance_threshold_percent}%",
            )
            
            # Merge多余的对
            pairs_to_merge = min(yes_balance, no_balance)
            
            if pairs_to_merge > 10.0:  # 至少10个Token才值得Merge
                success = await self._merge_positions(
                    self._current_market,
                    pairs_to_merge
                )
                
                if success:
                    logger.info(
                        "inventory_rebalanced",
                        merged=f"{pairs_to_merge:.2f}",
                    )
                    self.state.last_rebalance_time = now
    
    async def redeem_on_resolution(self, market: MarketMetadata) -> None:
        """
        市场结算后自动赎回获胜Token
        
        Args:
            market: 已结算的市场
        """
        if not self.enabled or not self.config.auto_redeem_enabled:
            logger.info("auto_redeem_disabled")
            return
        
        # ✅ V7 FIX: 检查是否已初始化
        if not self._initialized or self.w3 is None or self.account is None:
            logger.warning(
                "inventory_manager_not_initialized",
                action="skipping_redeem"
            )
            return
        
        logger.info(
            "checking_market_resolution",
            market_id=market.market_id[:8],
        )
        
        try:
            # 1. 查询市场结算状态
            is_resolved, winning_outcome = await self._check_market_resolution(market)
            
            if not is_resolved:
                logger.info(
                    "market_not_resolved_yet",
                    market_id=market.market_id[:8],
                )
                return
            
            # 2. 查询当前Token余额
            yes_balance, no_balance, _ = await self._get_balances(market)
            
            # 3. 确定需要赎回的Token
            if winning_outcome == "YES":
                if yes_balance <= 0:
                    logger.info("no_yes_tokens_to_redeem")
                    return
                redeem_token_id = market.token_ids[0]
                redeem_amount = yes_balance
            elif winning_outcome == "NO":
                if no_balance <= 0:
                    logger.info("no_no_tokens_to_redeem")
                    return
                redeem_token_id = market.token_ids[1]
                redeem_amount = no_balance
            else:
                logger.warning(
                    "unknown_winning_outcome",
                    outcome=winning_outcome,
                )
                return
            
            # 4. 执行赎回
            logger.info(
                "redeeming_positions",
                market_id=market.market_id[:8],
                winning_outcome=winning_outcome,
                amount=f"{redeem_amount:.2f}",
            )
            
            # ✅ FIX C4: Updated to use renamed method
            success = await self._redeem_single_token(market, redeem_token_id)
            
            if success:
                self.state.redeem_count += 1
                self.state.redeem_history.append(time.time())
                logger.info(
                    "redeem_success",
                    market_id=market.market_id[:8],
                    amount=f"{redeem_amount:.2f}",
                )
            else:
                logger.error(
                    "redeem_failed",
                    market_id=market.market_id[:8],
                )
                
        except Exception as e:
            logger.error(
                "redeem_on_resolution_error",
                error=str(e)[:200],
                market_id=market.market_id[:8],
                exc_info=True,
            )
    
    async def _check_market_resolution(
        self,
        market: MarketMetadata,
    ) -> Tuple[bool, Optional[str]]:
        """
        查询市场是否已结算
        
        Args:
            market: 市场元数据
            
        Returns:
            (is_resolved, winning_outcome)
            winning_outcome: "YES", "NO", or None
        """
        try:
            # 使用aiohttp查询Gamma API
            import aiohttp
            
            url = f"{self.settings.gamma_api_url}/events"
            params = {"id": market.condition_id}
            
            async with aiohttp.ClientSession() as session:
                async with session.get(url, params=params, timeout=5.0) as resp:
                    if resp.status != 200:
                        logger.warning(
                            "gamma_api_error",
                            status=resp.status,
                            market_id=market.market_id[:8],
                        )
                        return (False, None)
                    
                    data = await resp.json()
                    
                    # 检查市场状态
                    if not isinstance(data, list) or len(data) == 0:
                        return (False, None)
                    
                    event = data[0]
                    markets = event.get("markets", [])
                    
                    # 找到对应的market
                    target_market = None
                    for m in markets:
                        if m.get("id") == market.market_id:
                            target_market = m
                            break
                    
                    if not target_market:
                        return (False, None)
                    
                    # 检查结算状态
                    closed = target_market.get("closed", False)
                    outcome = target_market.get("outcome")
                    
                    if closed and outcome:
                        # outcome通常是"0"（NO）或"1"（YES）
                        winning_outcome = "YES" if outcome == "1" else "NO"
                        logger.info(
                            "market_resolved",
                            market_id=market.market_id[:8],
                            winning_outcome=winning_outcome,
                        )
                        return (True, winning_outcome)
                    
                    return (False, None)
                    
        except asyncio.TimeoutError:
            logger.warning(
                "gamma_api_timeout",
                market_id=market.market_id[:8],
            )
            return (False, None)
        except Exception as e:
            logger.error(
                "check_resolution_error",
                error=str(e)[:200],
                market_id=market.market_id[:8],
            )
            return (False, None)
    
    async def _redeem_single_token(
        self,
        market: MarketMetadata,
        token_id: str,
    ) -> bool:
        """
        赎回获胜Token
        
        注意：Polymarket的redeemPositions会赎回所有获胜Token，
        token_id参数用于日志记录，实际赎回使用index_sets=[1,2]
        
        Args:
            market: 市场元数据
            token_id: 获胜的Token ID (用于日志)
            
        Returns:
            True if successful
        """
        try:
            # 获取正确的合约地址
            contract_address = self._get_contract_address(market)
            
            logger.info(
                "redeem_positions_start",
                market_id=market.market_id[:8],
                token_id=token_id[:8],
                contract=contract_address[:8],
            )
            
            # 构建CTF合约实例
            ctf_contract = self.w3.eth.contract(
                address=Web3.to_checksum_address(contract_address),
                abi=REDEEM_POSITIONS_ABI
            )
            
            # Condition ID
            condition_id = market.condition_id
            if not condition_id.startswith('0x'):
                condition_id = '0x' + condition_id
            condition_id_bytes = bytes.fromhex(condition_id[2:])
            
            # Parent Collection ID
            parent_collection_id = b'\x00' * 32
            
            # Index Sets: [1, 2] for binary markets
            index_sets = [1, 2]
            
            # 构建交易
            tx = ctf_contract.functions.redeemPositions(
                Web3.to_checksum_address(self.contracts.usdc),
                parent_collection_id,
                condition_id_bytes,
                index_sets
            ).build_transaction({
                'from': Web3.to_checksum_address(self.proxy_address),
                'nonce': self.w3.eth.get_transaction_count(
                    Web3.to_checksum_address(self.proxy_address)
                ),
                'gas': 300000,
                'gasPrice': int(
                    self.w3.eth.gas_price * self.config.gas_price_multiplier
                ),
            })
            
            # 签名并发送
            signed_tx = self.account.sign_transaction(tx)
            tx_hash = self.w3.eth.send_raw_transaction(signed_tx.rawTransaction)
            
            logger.info(
                "redeem_tx_sent",
                tx_hash=tx_hash.hex(),
                market_id=market.market_id[:8],
            )
            
            # 等待确认（最多30秒）
            receipt = self.w3.eth.wait_for_transaction_receipt(
                tx_hash,
                timeout=30
            )
            
            if receipt.status == 1:
                logger.info(
                    "redeem_confirmed",
                    tx_hash=tx_hash.hex(),
                    gas_used=receipt.gasUsed,
                )
                # Note: redeem_count is updated by caller (redeem_on_resolution)
                return True
            else:
                logger.error(
                    "redeem_tx_failed",
                    tx_hash=tx_hash.hex(),
                    status=receipt.status,
                )
                return False
                
        except Exception as e:
            logger.error(
                "redeem_positions_error",
                error=str(e)[:200],
                market_id=market.market_id[:8],
                exc_info=True,
            )
            return False
    
    def get_state(self) -> InventoryState:
        """获取当前状态"""
        return self.state
    
    # ========================================================================
    # Private Methods - CTF Operations
    # ========================================================================
    
    async def _split_position(
        self,
        market: MarketMetadata,
        amount: float,
    ) -> bool:
        """
        Split USDC into YES+NO tokens
        
        Args:
            market: 市场元数据
            amount: Split数量（USDC）
            
        Returns:
            True if successful
        """
        try:
            # 转换为Wei（USDC是6位小数）
            amount_wei = int(amount * 1_000_000)
            
            # 获取正确的合约地址
            contract_address = self._get_contract_address(market)
            
            logger.info(
                "split_position_start",
                market_id=market.market_id[:8],
                amount=f"{amount:.2f}",
                contract=contract_address[:8],
                neg_risk=market.neg_risk,
            )
            
            # 1. 检查USDC Approval
            await self._ensure_usdc_approval(contract_address, amount_wei)
            
            # 2. 构建交易
            ctf_contract = self.w3.eth.contract(
                address=Web3.to_checksum_address(contract_address),
                abi=SPLIT_POSITION_ABI
            )
            
            # Condition ID（从市场元数据获取）
            condition_id = market.condition_id
            if not condition_id.startswith('0x'):
                condition_id = '0x' + condition_id
            condition_id_bytes = bytes.fromhex(condition_id[2:])
            
            # Partition: [1, 2] for binary markets (YES, NO)
            partition = [1, 2]
            
            # Parent Collection ID（标准市场为0x0）
            parent_collection_id = b'\x00' * 32
            
            # 构建交易
            tx = ctf_contract.functions.splitPosition(
                Web3.to_checksum_address(self.contracts.usdc),
                parent_collection_id,
                condition_id_bytes,
                partition,
                amount_wei
            ).build_transaction({
                'from': Web3.to_checksum_address(self.proxy_address),
                'nonce': self.w3.eth.get_transaction_count(
                    Web3.to_checksum_address(self.proxy_address)
                ),
                'gas': 300000,  # 估计的Gas
                'gasPrice': int(
                    self.w3.eth.gas_price * self.config.gas_price_multiplier
                ),
            })
            
            # 3. 签名并发送
            signed_tx = self.account.sign_transaction(tx)
            tx_hash = self.w3.eth.send_raw_transaction(signed_tx.rawTransaction)
            
            logger.info(
                "split_position_sent",
                tx_hash=tx_hash.hex()[:16],
            )
            
            # 4. 等待确认（最多60秒）
            receipt = self.w3.eth.wait_for_transaction_receipt(
                tx_hash,
                timeout=60
            )
            
            if receipt['status'] == 1:
                logger.info(
                    "split_position_success",
                    amount=f"{amount:.2f}",
                    tx_hash=tx_hash.hex()[:16],
                    gas_used=receipt['gasUsed'],
                )
                
                self.state.split_count += 1
                self.state.split_history.append(amount)
                return True
            else:
                logger.error(
                    "split_position_failed",
                    tx_hash=tx_hash.hex()[:16],
                    status=receipt['status'],
                )
                return False
        
        except Exception as e:
            logger.error(
                "split_position_error",
                error=str(e),
                market_id=market.market_id[:8],
            )
            return False
    
    async def _merge_positions(
        self,
        market: MarketMetadata,
        amount: float,
    ) -> bool:
        """
        Merge YES+NO tokens back to USDC
        
        Args:
            market: 市场元数据
            amount: Merge数量（Token对数）
            
        Returns:
            True if successful
        """
        try:
            amount_wei = int(amount * 1_000_000)
            contract_address = self._get_contract_address(market)
            
            logger.info(
                "merge_positions_start",
                market_id=market.market_id[:8],
                amount=f"{amount:.2f}",
                contract=contract_address[:8],
            )
            
            # 构建交易（类似Split，但调用mergePositions）
            ctf_contract = self.w3.eth.contract(
                address=Web3.to_checksum_address(contract_address),
                abi=MERGE_POSITIONS_ABI
            )
            
            condition_id = market.condition_id
            if not condition_id.startswith('0x'):
                condition_id = '0x' + condition_id
            condition_id_bytes = bytes.fromhex(condition_id[2:])
            
            partition = [1, 2]
            parent_collection_id = b'\x00' * 32
            
            tx = ctf_contract.functions.mergePositions(
                Web3.to_checksum_address(self.contracts.usdc),
                parent_collection_id,
                condition_id_bytes,
                partition,
                amount_wei
            ).build_transaction({
                'from': Web3.to_checksum_address(self.proxy_address),
                'nonce': self.w3.eth.get_transaction_count(
                    Web3.to_checksum_address(self.proxy_address)
                ),
                'gas': 300000,
                'gasPrice': int(
                    self.w3.eth.gas_price * self.config.gas_price_multiplier
                ),
            })
            
            signed_tx = self.account.sign_transaction(tx)
            tx_hash = self.w3.eth.send_raw_transaction(signed_tx.rawTransaction)
            
            logger.info("merge_positions_sent", tx_hash=tx_hash.hex()[:16])
            
            receipt = self.w3.eth.wait_for_transaction_receipt(tx_hash, timeout=60)
            
            if receipt['status'] == 1:
                logger.info(
                    "merge_positions_success",
                    amount=f"{amount:.2f}",
                    tx_hash=tx_hash.hex()[:16],
                )
                
                self.state.merge_count += 1
                self.state.merge_history.append(amount)
                return True
            else:
                logger.error("merge_positions_failed", tx_hash=tx_hash.hex()[:16])
                return False
        
        except Exception as e:
            logger.error("merge_positions_error", error=str(e))
            return False
    
    # ========================================================================
    # Helper Methods
    # ========================================================================
    
    def _get_contract_address(self, market: MarketMetadata) -> str:
        """获取正确的合约地址（Standard或NegRisk）"""
        if market.neg_risk:
            return self.contracts.negrisk_adapter
        return self.contracts.ctf_exchange
    
    async def _get_balances(
        self,
        market: MarketMetadata
    ) -> Tuple[float, float, float]:
        """
        获取YES、NO、USDC余额
        
        Returns:
            (yes_balance, no_balance, usdc_balance)
        """
        try:
            # USDC余额（简单）
            usdc_contract = self.w3.eth.contract(
                address=Web3.to_checksum_address(self.contracts.usdc),
                abi=BALANCE_OF_ABI
            )
            usdc_balance_wei = usdc_contract.functions.balanceOf(
                Web3.to_checksum_address(self.proxy_address)
            ).call()
            usdc_balance = usdc_balance_wei / 1_000_000  # 6 decimals
            
            # Token余额（CTF ERC1155合约）
            ctf_abi = [{
                "constant": True,
                "inputs": [
                    {"name": "account", "type": "address"},
                    {"name": "id", "type": "uint256"}
                ],
                "name": "balanceOf",
                "outputs": [{"name": "", "type": "uint256"}],
                "stateMutability": "view",
                "type": "function"
            }]
            
            ctf_contract = self.w3.eth.contract(
                address=Web3.to_checksum_address(self.contracts.conditional_tokens),
                abi=ctf_abi
            )
            
            proxy_checksum = Web3.to_checksum_address(self.proxy_address)
            
            # 查询YES Token余额
            # ✅ FIX: Handle both "0x" prefixed and non-prefixed token IDs
            yes_token_id_int = int(market.token_ids[0], 16) if market.token_ids[0].startswith("0x") else int(market.token_ids[0])
            yes_balance_wei = await asyncio.to_thread(
                ctf_contract.functions.balanceOf(proxy_checksum, yes_token_id_int).call
            )
            yes_balance = float(yes_balance_wei) / 1_000_000  # 6 decimals
            
            # 查询NO Token余额
            # ✅ FIX: Handle both "0x" prefixed and non-prefixed token IDs
            no_token_id_int = int(market.token_ids[1], 16) if market.token_ids[1].startswith("0x") else int(market.token_ids[1])
            no_balance_wei = await asyncio.to_thread(
                ctf_contract.functions.balanceOf(proxy_checksum, no_token_id_int).call
            )
            no_balance = float(no_balance_wei) / 1_000_000
            
            logger.debug(
                "inventory_balance_fetched",
                yes=f"{yes_balance:.2f}",
                no=f"{no_balance:.2f}",
                usdc=f"{usdc_balance:.2f}",
            )
            
            return (yes_balance, no_balance, usdc_balance)
        
        except Exception as e:
            logger.error("get_balances_error", error=str(e))
            return (0.0, 0.0, 0.0)
    
    async def _ensure_usdc_approval(
        self,
        spender: str,
        amount: int
    ) -> None:
        """确保USDC已授权给合约"""
        try:
            usdc_contract = self.w3.eth.contract(
                address=Web3.to_checksum_address(self.contracts.usdc),
                abi=APPROVE_ABI
            )
            
            # 授权最大值（简化，生产环境可以优化）
            max_approval = 2**256 - 1
            
            tx = usdc_contract.functions.approve(
                Web3.to_checksum_address(spender),
                max_approval
            ).build_transaction({
                'from': Web3.to_checksum_address(self.proxy_address),
                'nonce': self.w3.eth.get_transaction_count(
                    Web3.to_checksum_address(self.proxy_address)
                ),
                'gas': 100000,
                'gasPrice': self.w3.eth.gas_price,
            })
            
            signed_tx = self.account.sign_transaction(tx)
            tx_hash = self.w3.eth.send_raw_transaction(signed_tx.rawTransaction)
            
            logger.info("usdc_approval_sent", tx_hash=tx_hash.hex()[:16])
            
            receipt = self.w3.eth.wait_for_transaction_receipt(tx_hash, timeout=60)
            
            if receipt['status'] == 1:
                logger.info("usdc_approval_success")
            else:
                logger.error("usdc_approval_failed")
        
        except Exception as e:
            logger.error("usdc_approval_error", error=str(e))
    
    def _get_inventory_status(
        self,
        yes_balance: float,
        no_balance: float
    ) -> InventoryStatus:
        """判断库存状态"""
        min_balance = min(yes_balance, no_balance)
        total = yes_balance + no_balance
        
        if min_balance < self.config.min_inventory_per_side * 0.5:
            return InventoryStatus.CRITICAL
        elif min_balance < self.config.min_inventory_per_side:
            return InventoryStatus.LOW
        elif total > 1.0:
            imbalance_pct = abs(yes_balance - no_balance) / total * 100.0
            if imbalance_pct > self.config.rebalance_threshold_percent:
                return InventoryStatus.IMBALANCED
        
        return InventoryStatus.SUFFICIENT
