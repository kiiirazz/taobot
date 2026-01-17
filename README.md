# dTAO Data Collection System

A production-grade data collection system for the Bittensor dTAO protocol, designed for trading signal generation and backtesting.

## Features

- **Official Taoflow EMA**: Ground truth emission metrics (post-Nov 2025 model)
- **Pool State Tracking**: AMM reserves, prices, liquidity depth
- **Event Detection**: Swap events, alpha stake changes, whale coordination
- **Validator Classification**: Tier-based (whale/significant/minor) by ROOT stake share
- **Gap Recovery**: Automatic warmup periods after collection interruptions
- **Time-Series Storage**: QuestDB for efficient backtesting queries

## Quick Start

### 1. Start Infrastructure

```bash
docker compose up -d
```

This starts:
- **QuestDB** on ports 9000 (web), 8812 (PostgreSQL)
- **Redis** on port 6379

### 2. Install Dependencies

```bash
pip install -r requirements.txt
```

Note: Requires Bittensor SDK v8.x to be installed.

### 3. Initialize Database

```bash
python main.py --init-db
```

Or use the dedicated script:

```bash
python scripts/init_db.py
```

### 4. Run Collector

```bash
python main.py
```

### 5. Check Status

```bash
python main.py --status
```

## Configuration

Copy `.env.example` to `.env` and customize:

```bash
cp .env.example .env
```

Key settings:

| Variable | Default | Description |
|----------|---------|-------------|
| `BITTENSOR_NETWORK` | finney | Network to connect to |
| `MONITORED_SUBNETS` | 64,51,62,... | Subnets to monitor |
| `COLLECTION_INTERVAL` | 60 | Seconds between collection cycles |
| `SWAP_THRESHOLD_TAO` | 50.0 | Min TAO for swap detection |
| `TIER_1_THRESHOLD_PCT` | 0.5 | Whale threshold (% of total stake) |

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                     Main Collection Loop                         │
│                        (60s cycles)                              │
└─────────────────────────────────────────────────────────────────┘
                              │
        ┌─────────────────────┼─────────────────────┐
        ▼                     ▼                     ▼
┌───────────────┐   ┌─────────────────┐   ┌─────────────────┐
│   Bittensor   │   │  Event Detection │   │  Gap Recovery   │
│   SDK Client  │   │  - Swaps         │   │  - Warmup       │
│               │   │  - Stakes        │   │  - Cache clear  │
│  - Metagraph  │   │  - Whale coord   │   │                 │
│  - Taoflow    │   │                  │   │                 │
│  - Delegates  │   │                  │   │                 │
└───────┬───────┘   └────────┬────────┘   └────────┬────────┘
        │                    │                     │
        └────────────────────┼─────────────────────┘
                             ▼
        ┌─────────────────────────────────────────┐
        │              Redis Cache                 │
        │  - Pool states  - Alpha stakes          │
        │  - Velocities   - Price history         │
        │  - Warmup state - Whale watchlist       │
        └────────────────────┬────────────────────┘
                             │
                             ▼
        ┌─────────────────────────────────────────┐
        │             QuestDB Storage              │
        │                                          │
        │  20+ time-series tables                 │
        │  - official_taoflow_ema (GROUND TRUTH)  │
        │  - pool_states, subnet_metrics          │
        │  - swap_events, alpha_stake_events      │
        │  - whale_coordination_events            │
        │  - validator_weights, delegates         │
        └─────────────────────────────────────────┘
```

## Database Tables

### Core Tables (Ground Truth & Primary Signals)
- `official_taoflow_ema` - Official emission EMA from chain
- `pool_states` - AMM pool snapshots
- `subnet_metrics` - Aggregate subnet metrics
- `validator_weights` - Root validator weight allocations
- `reward_timing` - Tempo and reward scheduling
- `network_state` - Network-wide aggregates
- `price_momentum` - 5m/15m/1h price trends
- `tao_usd_price` - External TAO/USD price

### Event Tables (Discrete Occurrences)
- `swap_events` - Large pool swaps (≥50 TAO)
- `alpha_stake_events` - Validator stake changes
- `whale_coordination_events` - Multi-whale signals
- `data_gaps` - Gap recovery audit trail

### Extended Tables (Whale Attribution)
- `delegate_snapshots` - Validator info with nominators
- `delegate_subnet_stakes` - Per-subnet stake breakdown
- `whale_positions` - Cross-subnet whale positions
- `whale_position_changes` - Position change events
- `subnet_performance_metrics` - Health metrics
- `dividend_distributions` - Reward tracking
- `validator_metadata` - Multi-hotkey detection

## Signal Hierarchy

| Tier | Signal | Description |
|------|--------|-------------|
| **0** | Official Taoflow EMA | Ground truth for emissions (chain value) |
| **1** | Pool Data | Price discovery, large swaps |
| **2** | Alpha Stake (~82% influence) | Per-validator stake movements |
| **3** | Root Weights (~18%, declining) | Validator preferences (legacy) |
| **4** | Derived Signals | Whale coordination, momentum |

## Gap Recovery

When collection restarts after interruption:

| Gap Duration | Tier | Action |
|--------------|------|--------|
| < 5 minutes | Minor | Normal operation |
| 5 min - 6 hours | Standard | Clear delta caches, 2 warmup cycles |
| > 6 hours | Extended | Clear all state, 5 warmup cycles |

During warmup:
- Events are **suppressed** (no false signals)
- Snapshots are **tagged** with `is_warmup=1`
- Gaps are **logged** to `data_gaps` table

## Querying Data

Access QuestDB web console at http://localhost:9000

Example queries:

```sql
-- Recent whale swap events
SELECT * FROM swap_events 
WHERE swap_tao_amount > 100 
ORDER BY timestamp DESC 
LIMIT 10;

-- Subnets with zero emissions (negative Taoflow EMA)
SELECT netuid, official_ema_tao, emission_share_pct 
FROM official_taoflow_ema 
WHERE is_zero_emission = 1 
  AND timestamp > dateadd('h', -1, now());

-- Alpha stake events by tier
SELECT validator_tier, count() as events, sum(alpha_stake_delta) as total_delta
FROM alpha_stake_events
WHERE timestamp > dateadd('d', -1, now())
GROUP BY validator_tier;

-- Price momentum leaders
SELECT netuid, momentum_1h, trend_direction
FROM price_momentum
WHERE timestamp = (SELECT max(timestamp) FROM price_momentum)
ORDER BY momentum_1h DESC;
```

## Development

### Project Structure

```
tao-data-collection/
├── docker-compose.yml      # Infrastructure
├── requirements.txt        # Python dependencies
├── config.py               # Configuration
├── main.py                 # Entry point
├── src/
│   ├── collector/          # Collection logic
│   │   ├── core.py         # Main orchestrator
│   │   ├── sdk_client.py   # Bittensor SDK wrapper
│   │   └── external.py     # CoinGecko client
│   ├── detection/          # Event detection
│   │   ├── events.py       # Swap & stake events
│   │   ├── tiers.py        # Validator classification
│   │   └── whale.py        # Coordination detection
│   ├── storage/            # Data persistence
│   │   ├── questdb.py      # QuestDB client
│   │   ├── redis_cache.py  # Redis cache
│   │   └── schemas.py      # Table definitions
│   ├── recovery/           # Gap handling
│   │   └── gap_handler.py  # Warmup management
│   └── models/             # Data types
│       └── types.py        # Dataclasses
└── scripts/
    └── init_db.py          # Database setup
```

### Key Design Decisions

1. **Single SDK call per subnet**: `get_metagraph_info()` provides all subnet data
2. **Price calculation**: Always `tao_reserve / alpha_reserve`, never `moving_price`
3. **Relative thresholds**: Validator tiers based on % of total stake
4. **Event suppression**: No events during warmup to prevent false signals
5. **Correctness > Continuity**: Gap recovery prioritizes data integrity

## License

MIT





