"""
QuestDB Schema Definitions for dTAO Data Collection System.

All tables use:
- TIMESTAMP(timestamp) for time-series queries
- PARTITION BY DAY for efficient data management
- WAL (Write-Ahead Log) for durability

Note: QuestDB doesn't support traditional PRIMARY KEY constraints.
Uniqueness is enforced at the application level.
"""

# All table names for iteration
TABLE_NAMES = [
    # Core tables
    "official_taoflow_ema",
    "pool_states",
    "subnet_metrics",
    "validator_weights",
    "reward_timing",
    "network_state",
    "price_momentum",
    "tao_usd_price",
    
    # Event tables
    "swap_events",
    "alpha_stake_events",
    "whale_coordination_events",
    "data_gaps",
    
    # Flow tracking
    "tao_flow_ema",
    
    # Extended tables
    "delegate_snapshots",
    "delegate_subnet_stakes",
    "whale_positions",
    "whale_position_changes",
    "subnet_performance_metrics",
    "dividend_distributions",
    "validator_metadata",
    
    # Observability
    "cycle_results",
]

# =============================================================================
# SCHEMA SQL - QuestDB DDL Statements
# =============================================================================

SCHEMA_SQL = """
-- =============================================================================
-- CORE TABLES - Ground Truth & Primary Signals
-- =============================================================================

-- Official Taoflow EMA - GROUND TRUTH for emissions (post-Nov 2025)
CREATE TABLE IF NOT EXISTS official_taoflow_ema (
    timestamp TIMESTAMP,
    netuid INT,
    block_number LONG,
    official_ema_tao DOUBLE,
    is_zero_emission INT,
    ema_last_updated_block LONG,
    emission_share_pct DOUBLE,
    emission_rank INT,
    total_positive_ema DOUBLE,
    active_subnets INT,
    zero_emission_subnets INT,
    hour_utc INT,
    day_of_week INT
) TIMESTAMP(timestamp) PARTITION BY DAY WAL;

-- Pool States - Price discovery mechanism
CREATE TABLE IF NOT EXISTS pool_states (
    timestamp TIMESTAMP,
    netuid INT,
    block_number LONG,
    tao_reserve DOUBLE,
    alpha_reserve DOUBLE,
    alpha_price_tao DOUBLE,
    liquidity_depth DOUBLE,
    volume_24h_tao DOUBLE,
    pool_ratio DOUBLE,
    pool_ratio_delta DOUBLE,
    alpha_outstanding DOUBLE,
    outstanding_ratio DOUBLE,
    emission_share_pct DOUBLE,
    network_total_price DOUBLE,
    emission_rank INT,
    is_warmup INT,
    tao_delta DOUBLE,
    volume_24h_calculated DOUBLE
) TIMESTAMP(timestamp) PARTITION BY DAY WAL;

-- Subnet Metrics - Aggregate metrics
CREATE TABLE IF NOT EXISTS subnet_metrics (
    timestamp TIMESTAMP,
    netuid INT,
    block_number LONG,
    total_stake DOUBLE,
    stake_delta DOUBLE,
    stake_velocity DOUBLE,
    stake_acceleration DOUBLE,
    validator_count INT,
    top_validator_stake_pct DOUBLE,
    hhi DOUBLE,
    miner_count INT,
    emission_per_block DOUBLE,
    is_warmup INT
) TIMESTAMP(timestamp) PARTITION BY DAY WAL;

-- Validator Weights - Root weight allocations (from netuid=0)
CREATE TABLE IF NOT EXISTS validator_weights (
    timestamp TIMESTAMP,
    netuid INT,
    validator_hotkey STRING,
    weight DOUBLE,
    stake DOUBLE,
    stake_share_pct DOUBLE,
    block_number LONG,
    validator_tier INT,
    hour_utc INT,
    day_of_week INT
) TIMESTAMP(timestamp) PARTITION BY DAY WAL;

-- Reward Timing - Tempo tracking
CREATE TABLE IF NOT EXISTS reward_timing (
    timestamp TIMESTAMP,
    netuid INT,
    block_number LONG,
    tempo INT,
    blocks_since_last_step INT,
    blocks_until_next_step INT,
    estimated_next_step_time TIMESTAMP,
    last_step_block LONG
) TIMESTAMP(timestamp) PARTITION BY DAY WAL;

-- Network State - Network-wide aggregates
CREATE TABLE IF NOT EXISTS network_state (
    timestamp TIMESTAMP,
    block_number LONG,
    total_subnets INT,
    active_subnets INT,
    total_stake DOUBLE,
    total_emission DOUBLE,
    average_alpha_price DOUBLE,
    median_alpha_price DOUBLE,
    total_pool_tao DOUBLE,
    hour_utc INT,
    day_of_week INT
) TIMESTAMP(timestamp) PARTITION BY DAY WAL;

-- Price Momentum - Trend analysis
CREATE TABLE IF NOT EXISTS price_momentum (
    timestamp TIMESTAMP,
    netuid INT,
    block_number LONG,
    price_current DOUBLE,
    price_5m_ago DOUBLE,
    price_15m_ago DOUBLE,
    price_1h_ago DOUBLE,
    momentum_5m DOUBLE,
    momentum_15m DOUBLE,
    momentum_1h DOUBLE,
    trend_direction INT
) TIMESTAMP(timestamp) PARTITION BY DAY WAL;

-- TAO/USD Price - External price data
CREATE TABLE IF NOT EXISTS tao_usd_price (
    timestamp TIMESTAMP,
    price_usd DOUBLE,
    volume_24h_usd DOUBLE,
    market_cap_usd DOUBLE,
    price_change_24h_pct DOUBLE
) TIMESTAMP(timestamp) PARTITION BY DAY WAL;

-- =============================================================================
-- EVENT TABLES - Discrete Occurrences
-- =============================================================================

-- Swap Events - Large pool trades
CREATE TABLE IF NOT EXISTS swap_events (
    timestamp TIMESTAMP,
    event_id STRING,
    netuid INT,
    block_number LONG,
    tao_delta DOUBLE,
    alpha_delta DOUBLE,
    swap_tao_amount DOUBLE,
    swap_direction STRING,
    price_before DOUBLE,
    price_after DOUBLE,
    price_impact_pct DOUBLE,
    theoretical_impact_pct DOUBLE,
    pool_tao_before DOUBLE,
    pool_tao_after DOUBLE,
    pool_alpha_before DOUBLE,
    pool_alpha_after DOUBLE,
    swap_pct_of_pool DOUBLE
) TIMESTAMP(timestamp) PARTITION BY DAY WAL;

-- Alpha Stake Events - PRIMARY trading signal
CREATE TABLE IF NOT EXISTS alpha_stake_events (
    timestamp TIMESTAMP,
    event_id STRING,
    validator_hotkey STRING,
    validator_tier INT,
    validator_root_stake DOUBLE,
    validator_root_stake_share_pct DOUBLE,
    netuid INT,
    prev_tao_stake DOUBLE,
    prev_alpha_stake DOUBLE,
    new_tao_stake DOUBLE,
    new_alpha_stake DOUBLE,
    tao_stake_delta DOUBLE,
    alpha_stake_delta DOUBLE,
    tao_stake_delta_pct DOUBLE,
    block_number LONG,
    pool_tao_reserve DOUBLE,
    pool_alpha_price DOUBLE,
    hour_utc INT,
    day_of_week INT
) TIMESTAMP(timestamp) PARTITION BY DAY WAL;

-- Whale Coordination Events - Multi-whale signals
CREATE TABLE IF NOT EXISTS whale_coordination_events (
    timestamp TIMESTAMP,
    event_id STRING,
    netuid INT,
    block_number LONG,
    coordination_type STRING,
    whale_count INT,
    total_stake_moved DOUBLE,
    average_move_pct DOUBLE,
    whale_hotkeys STRING,
    confidence_score DOUBLE,
    hour_utc INT,
    day_of_week INT
) TIMESTAMP(timestamp) PARTITION BY DAY WAL;

-- Data Gaps - Gap recovery audit
CREATE TABLE IF NOT EXISTS data_gaps (
    timestamp TIMESTAMP,
    gap_start TIMESTAMP,
    gap_end TIMESTAMP,
    gap_duration_seconds LONG,
    gap_tier INT,
    warmup_cycles_required INT,
    affected_tables STRING,
    recovery_action STRING
) TIMESTAMP(timestamp) PARTITION BY DAY WAL;

-- =============================================================================
-- FLOW TRACKING - Sentiment Analysis
-- =============================================================================

-- Tao Flow EMA - Validator commitment sentiment
CREATE TABLE IF NOT EXISTS tao_flow_ema (
    timestamp TIMESTAMP,
    netuid INT,
    block_number LONG,
    net_tao_flow DOUBLE,
    daily_cumulative DOUBLE,
    cumulative_flow_7d DOUBLE,
    flow_ema_30d DOUBLE,
    flow_ema_30d_prev DOUBLE,
    flow_trend DOUBLE,
    data_days INT,
    confidence_pct DOUBLE,
    ema_warning INT,
    hour_utc INT,
    day_of_week INT,
    is_warmup INT
) TIMESTAMP(timestamp) PARTITION BY DAY WAL;

-- =============================================================================
-- EXTENDED TABLES - Whale Attribution & Performance
-- =============================================================================

-- Delegate Snapshots - Validator info
CREATE TABLE IF NOT EXISTS delegate_snapshots (
    timestamp TIMESTAMP,
    validator_hotkey STRING,
    validator_coldkey STRING,
    total_stake DOUBLE,
    nominator_count INT,
    take_rate DOUBLE,
    validator_permit INT,
    return_per_1000 DOUBLE,
    registrations STRING,
    block_number LONG
) TIMESTAMP(timestamp) PARTITION BY DAY WAL;

-- Delegate Subnet Stakes - Per-subnet breakdown
CREATE TABLE IF NOT EXISTS delegate_subnet_stakes (
    timestamp TIMESTAMP,
    validator_hotkey STRING,
    netuid INT,
    tao_stake DOUBLE,
    alpha_stake DOUBLE,
    combined_stake_weight DOUBLE,
    block_number LONG
) TIMESTAMP(timestamp) PARTITION BY DAY WAL;

-- Whale Positions - Cross-subnet positions
CREATE TABLE IF NOT EXISTS whale_positions (
    timestamp TIMESTAMP,
    coldkey STRING,
    total_staked_tao DOUBLE,
    subnet_count INT,
    largest_position_netuid INT,
    largest_position_tao DOUBLE,
    concentration_hhi DOUBLE,
    block_number LONG
) TIMESTAMP(timestamp) PARTITION BY DAY WAL;

-- Whale Position Changes - Position change events
CREATE TABLE IF NOT EXISTS whale_position_changes (
    timestamp TIMESTAMP,
    coldkey STRING,
    netuid INT,
    prev_stake DOUBLE,
    new_stake DOUBLE,
    stake_delta DOUBLE,
    stake_delta_pct DOUBLE,
    action STRING,
    block_number LONG
) TIMESTAMP(timestamp) PARTITION BY DAY WAL;

-- Subnet Performance Metrics - Health metrics
CREATE TABLE IF NOT EXISTS subnet_performance_metrics (
    timestamp TIMESTAMP,
    netuid INT,
    block_number LONG,
    average_incentive DOUBLE,
    average_trust DOUBLE,
    average_consensus DOUBLE,
    active_validator_pct DOUBLE,
    average_dividends DOUBLE,
    emission_efficiency DOUBLE
) TIMESTAMP(timestamp) PARTITION BY DAY WAL;

-- Dividend Distributions - Reward tracking
CREATE TABLE IF NOT EXISTS dividend_distributions (
    timestamp TIMESTAMP,
    netuid INT,
    block_number LONG,
    total_tao_dividends DOUBLE,
    total_alpha_dividends DOUBLE,
    top_validator_share DOUBLE,
    gini_coefficient DOUBLE
) TIMESTAMP(timestamp) PARTITION BY DAY WAL;

-- Validator Metadata - Multi-hotkey detection
CREATE TABLE IF NOT EXISTS validator_metadata (
    timestamp TIMESTAMP,
    validator_hotkey STRING,
    validator_coldkey STRING,
    registered_subnets STRING,
    child_hotkeys STRING,
    parent_hotkeys STRING,
    is_multi_hotkey_operation INT,
    block_number LONG
) TIMESTAMP(timestamp) PARTITION BY DAY WAL;

-- =============================================================================
-- OBSERVABILITY TABLES - System Health
-- =============================================================================

-- Cycle Results - Per-cycle collection outcomes
CREATE TABLE IF NOT EXISTS cycle_results (
    timestamp TIMESTAMP,
    cycle_number LONG,
    block_number LONG,
    total_subnets INT,
    successful_subnets INT,
    failed_subnets INT,
    cycle_duration_ms DOUBLE,
    collection_duration_ms DOUBLE,
    write_duration_ms DOUBLE,
    failed_subnet_list STRING,
    error_summary STRING,
    phase STRING
) TIMESTAMP(timestamp) PARTITION BY DAY WAL;
"""

# =============================================================================
# INDEX CREATION (Optional - QuestDB auto-indexes timestamp)
# =============================================================================

INDEX_SQL = """
-- QuestDB automatically creates indexes on the designated timestamp column
-- Additional symbol indexes can be created for frequently filtered columns

-- Note: Symbol indexes in QuestDB are for STRING columns only
-- Uncomment if needed for specific query patterns:

-- ALTER TABLE pool_states ALTER COLUMN netuid ADD INDEX;
-- ALTER TABLE alpha_stake_events ALTER COLUMN validator_hotkey ADD INDEX;
-- ALTER TABLE whale_positions ALTER COLUMN coldkey ADD INDEX;
"""





