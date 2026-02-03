"""
Iron Dome V6.7 - Market Data Feeds Package
GodsEye 2.0 Architecture

Multi-venue price feeds for UMA settlement alignment.
"""

from .binance_feed import BinanceFeed
from .coinbase_feed import CoinbaseFeed
from .bitstamp_feed_v2 import BitstampFeedV2

__all__ = [
    "BinanceFeed",
    "CoinbaseFeed",
    "BitstampFeedV2",
]
