# Iron Dome - Polymarket Market Making Bot

A high-frequency market making bot for Polymarket prediction markets, built with Python.

## Features

- **GodsEye 2.0**: Multi-venue price fusion (Coinbase + Binance + Bitstamp)
- **Advanced Pricing**: Fee Curve + Gamma Protection + Zone Strategy
- **Circuit Breaker**: Global risk management with 6 safety checks
- **Diff Engine**: Smart order synchronization (no naked cancellations)
- **Telegram Integration**: Real-time notifications and control
- **15-Minute Market Optimization**: Tuned for short-term crypto markets

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                        Iron Dome                            │
├─────────────────────────────────────────────────────────────┤
│  Navigator     │  Market Discovery & Rotation               │
│  Shield        │  Order Management (Diff Engine)            │
│  Guard         │  Price Oracle & Validation                 │
│  Hands         │  CLOB API Client                           │
│  Pricing       │  Fee Curve + Gamma + Zone Strategy         │
│  Circuit Breaker │  Risk Management & Safety                │
│  Courier       │  Telegram Notifications                    │
└─────────────────────────────────────────────────────────────┘
```

## Quick Start

### 1. Install Dependencies

```bash
pip install -r requirements.txt
```

### 2. Configure Environment

```bash
cp .env.example .env
# Edit .env with your credentials
```

### 3. Run

```bash
python -m src.main
```

## Configuration

Key parameters in `.env`:

| Parameter | Description | Default |
|-----------|-------------|---------|
| `BASE_SPREAD_BPS` | Base spread in basis points | 12 |
| `MAX_POSITION_SIZE` | Maximum position (USDC) | 1000 |
| `GAMMA_EXIT_TIME_SECONDS` | Exit before expiry (seconds) | 90 |
| `LATENCY_CRITICAL_MS` | Stop trading threshold | 100 |

## Risk Management

- **Daily Loss Limit**: Auto-stop on max daily loss
- **Position Limit**: Cap total exposure
- **Losing Streak**: Pause after consecutive losses
- **API Health**: Monitor error rates
- **Drawdown Protection**: Global portfolio protection

## Data Sources

| Source | Weight | Purpose |
|--------|--------|---------|
| Coinbase | 40% | UMA settlement reference |
| Binance | 30% | Speed & liquidity |
| Bitstamp | 15% | Backup & validation |

## License

MIT License

## Disclaimer

This software is for educational purposes only. Trading prediction markets carries significant risk. Use at your own risk.
