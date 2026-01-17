"""
QuestDB Client for dTAO Data Collection System.

Features:
- Connection pooling via psycopg3
- Direct SQL formatting (QuestDB doesn't support parameterized queries well)
- Type normalization for consistent storage
- Batch insert support
- Graceful error handling

Note: QuestDB's PostgreSQL wire protocol has limited support for parameterized
queries, so we use direct SQL string formatting with proper escaping.
"""

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
import json
import re

import psycopg
from psycopg_pool import AsyncConnectionPool
import structlog

from config import config
from src.models.types import (
    OfficialTaoflowEMA,
    PoolState,
    SubnetMetrics,
    ValidatorWeight,
    RewardTiming,
    NetworkState,
    PriceMomentum,
    TaoUsdPrice,
    SwapEvent,
    AlphaStakeEvent,
    WhaleCoordinationEvent,
    DataGap,
    TaoFlowEMA,
    DelegateSnapshot,
    DelegateSubnetStake,
    WhalePosition,
    WhalePositionChange,
    SubnetPerformanceMetrics,
    DividendDistribution,
    ValidatorMetadata,
    ValidatorTier,
    SwapDirection,
    GapTier,
)
from .schemas import SCHEMA_SQL


logger = structlog.get_logger(__name__)


def _normalize_float(value: Any) -> float:
    """Normalize value to float for QuestDB."""
    if value is None:
        return 0.0
    if hasattr(value, 'tao'):  # Bittensor Balance object
        return float(value.tao)
    return float(value)


def _normalize_int(value: Any) -> int:
    """Normalize value to int."""
    if value is None:
        return 0
    return int(value)


def _to_naive_utc(dt: datetime) -> datetime:
    """Convert datetime to naive UTC (QuestDB requirement)."""
    if dt is None:
        return datetime.utcnow()
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc)
    return dt.replace(tzinfo=None)


def _bool_to_int(value: bool) -> int:
    """Convert boolean to int for QuestDB."""
    return 1 if value else 0


def _format_timestamp(dt: datetime) -> str:
    """Format datetime for QuestDB SQL."""
    naive = _to_naive_utc(dt)
    return f"'{naive.strftime('%Y-%m-%dT%H:%M:%S.%f')}Z'"


def _escape_string(value: str) -> str:
    """Escape string for SQL (prevent injection)."""
    if value is None:
        return "''"
    # Escape single quotes by doubling them
    escaped = str(value).replace("'", "''")
    return f"'{escaped}'"


def _list_to_json(value: List) -> str:
    """Convert list to JSON string for storage."""
    json_str = json.dumps(value) if value else "[]"
    return _escape_string(json_str)


class QuestDBClient:
    """
    Async QuestDB client with connection pooling.
    
    Uses direct SQL formatting because QuestDB's PG wire protocol
    has limited support for parameterized queries.
    """
    
    def __init__(self):
        self.config = config.questdb
        self._pool: Optional[AsyncConnectionPool] = None
        self._logger = logger.bind(component="questdb")
    
    async def connect(self) -> None:
        """Initialize connection pool."""
        self._logger.info("Connecting to QuestDB", host=self.config.host, port=self.config.port)
        
        self._pool = AsyncConnectionPool(
            conninfo=self.config.connection_string,
            min_size=self.config.min_pool_size,
            max_size=self.config.max_pool_size,
            open=False,
        )
        await self._pool.open()
        await self._pool.wait()
        
        self._logger.info("QuestDB connection pool established")
    
    async def close(self) -> None:
        """Close connection pool."""
        if self._pool:
            await self._pool.close()
            self._logger.info("QuestDB connection pool closed")
    
    async def initialize_schema(self) -> None:
        """Create all tables if they don't exist."""
        self._logger.info("Initializing QuestDB schema")
        
        import re
        # Remove SQL comments
        clean_sql = re.sub(r'--.*$', '', SCHEMA_SQL, flags=re.MULTILINE)
        statements = [s.strip() for s in clean_sql.split(';') if s.strip()]
        
        self._logger.info(f"Found {len(statements)} schema statements")
        
        async with self._pool.connection() as conn:
            for statement in statements:
                if statement and 'CREATE TABLE' in statement.upper():
                    try:
                        await conn.execute(statement)
                        match = re.search(r'CREATE TABLE IF NOT EXISTS\s+(\w+)', statement, re.IGNORECASE)
                        if match:
                            self._logger.debug(f"Created table: {match.group(1)}")
                    except Exception as e:
                        if "already exists" not in str(e).lower():
                            self._logger.warning("Schema statement failed", error=str(e))
        
        self._logger.info("Schema initialization complete")
    
    async def health_check(self) -> bool:
        """Check database connectivity."""
        try:
            async with self._pool.connection() as conn:
                await conn.execute("SELECT 1")
                return True
        except Exception as e:
            self._logger.error("Health check failed", error=str(e))
            return False
    
    async def get_last_collection_time(self) -> Optional[datetime]:
        """Get timestamp of last collection for gap detection."""
        try:
            async with self._pool.connection() as conn:
                result = await conn.execute("SELECT max(timestamp) FROM pool_states")
                row = await result.fetchone()
                if row and row[0]:
                    return row[0]
        except Exception as e:
            self._logger.warning("Could not get last collection time", error=str(e))
        return None
    
    async def get_24h_volume_calculated(self, netuid: int) -> float:
        """
        Calculate 24h trading volume for a subnet by summing absolute TAO deltas.
        
        This provides an ACCURATE 24h volume by summing all pool TAO reserve changes
        over the last 24 hours. Much more reliable than SDK's subnet_volume field.
        
        Args:
            netuid: Subnet ID
            
        Returns:
            Sum of absolute TAO deltas over 24h (TAO volume)
        """
        try:
            async with self._pool.connection() as conn:
                # Sum absolute tao_delta values over the last 24 hours
                result = await conn.execute(f"""
                    SELECT COALESCE(SUM(ABS(tao_delta)), 0) as volume_24h
                    FROM pool_states
                    WHERE netuid = {_normalize_int(netuid)}
                    AND timestamp > dateadd('h', -24, now())
                    AND tao_delta IS NOT NULL
                """)
                row = await result.fetchone()
                if row and row[0] is not None:
                    return float(row[0])
        except Exception as e:
            self._logger.warning(
                "Could not calculate 24h volume",
                netuid=netuid,
                error=str(e)
            )
        return 0.0
    
    async def get_24h_volumes_all_subnets(self, netuids: List[int]) -> Dict[int, float]:
        """
        Calculate 24h trading volumes for multiple subnets efficiently.
        
        Args:
            netuids: List of subnet IDs
            
        Returns:
            Dict mapping netuid -> 24h TAO volume
        """
        volumes = {}
        try:
            async with self._pool.connection() as conn:
                # Single query for all subnets
                netuid_list = ','.join(str(n) for n in netuids)
                result = await conn.execute(f"""
                    SELECT netuid, COALESCE(SUM(ABS(tao_delta)), 0) as volume_24h
                    FROM pool_states
                    WHERE netuid IN ({netuid_list})
                    AND timestamp > dateadd('h', -24, now())
                    AND tao_delta IS NOT NULL
                    GROUP BY netuid
                """)
                rows = await result.fetchall()
                for row in rows:
                    volumes[int(row[0])] = float(row[1])
        except Exception as e:
            self._logger.warning("Could not calculate 24h volumes", error=str(e))
        
        # Ensure all requested netuids have an entry (0.0 if no data)
        for netuid in netuids:
            if netuid not in volumes:
                volumes[netuid] = 0.0
        
        return volumes
    
    async def _execute(self, query: str) -> None:
        """Execute a query."""
        async with self._pool.connection() as conn:
            await conn.execute(query)
    
    # =========================================================================
    # CORE TABLE INSERTS
    # =========================================================================
    
    async def insert_official_taoflow_ema(self, data: OfficialTaoflowEMA) -> None:
        """Insert official Taoflow EMA record."""
        query = f"""
            INSERT INTO official_taoflow_ema (
                timestamp, netuid, block_number, official_ema_tao, is_zero_emission,
                ema_last_updated_block, emission_share_pct, emission_rank, 
                total_positive_ema, active_subnets, zero_emission_subnets,
                hour_utc, day_of_week
            ) VALUES (
                {_format_timestamp(data.timestamp)},
                {_normalize_int(data.netuid)},
                {_normalize_int(data.block_number)},
                {_normalize_float(data.official_ema_tao)},
                {_bool_to_int(data.is_zero_emission)},
                {_normalize_int(data.ema_last_updated_block)},
                {_normalize_float(data.emission_share_pct)},
                {_normalize_int(data.emission_rank)},
                {_normalize_float(data.total_positive_ema)},
                {_normalize_int(data.active_subnets)},
                {_normalize_int(data.zero_emission_subnets)},
                {_normalize_int(data.hour_utc)},
                {_normalize_int(data.day_of_week)}
            )
        """
        await self._execute(query)
    
    async def insert_official_taoflow_ema_batch(self, records: List[OfficialTaoflowEMA]) -> None:
        """Batch insert official Taoflow EMA records."""
        if not records:
            return
        
        for d in records:
            await self.insert_official_taoflow_ema(d)
    
    async def insert_pool_state(self, data: PoolState) -> None:
        """Insert pool state snapshot."""
        query = f"""
            INSERT INTO pool_states (
                timestamp, netuid, block_number, tao_reserve, alpha_reserve,
                alpha_price_tao, liquidity_depth, volume_24h_tao, pool_ratio,
                pool_ratio_delta, alpha_outstanding, outstanding_ratio,
                emission_share_pct, network_total_price, emission_rank, is_warmup,
                tao_delta, volume_24h_calculated
            ) VALUES (
                {_format_timestamp(data.timestamp)},
                {_normalize_int(data.netuid)},
                {_normalize_int(data.block_number)},
                {_normalize_float(data.tao_reserve)},
                {_normalize_float(data.alpha_reserve)},
                {_normalize_float(data.alpha_price_tao)},
                {_normalize_float(data.liquidity_depth)},
                {_normalize_float(data.volume_24h_tao)},
                {_normalize_float(data.pool_ratio)},
                {_normalize_float(data.pool_ratio_delta)},
                {_normalize_float(data.alpha_outstanding)},
                {_normalize_float(data.outstanding_ratio)},
                {_normalize_float(data.emission_share_pct)},
                {_normalize_float(data.network_total_price)},
                {_normalize_int(data.emission_rank)},
                {_bool_to_int(data.is_warmup)},
                {_normalize_float(data.tao_delta)},
                {_normalize_float(data.volume_24h_calculated)}
            )
        """
        await self._execute(query)
    
    async def insert_pool_state_batch(self, records: List[PoolState]) -> None:
        """Batch insert pool state records."""
        if not records:
            return
        for d in records:
            await self.insert_pool_state(d)
    
    async def insert_subnet_metrics(self, data: SubnetMetrics) -> None:
        """Insert subnet metrics snapshot."""
        velocity = 'NULL' if data.stake_velocity is None else _normalize_float(data.stake_velocity)
        accel = 'NULL' if data.stake_acceleration is None else _normalize_float(data.stake_acceleration)
        
        query = f"""
            INSERT INTO subnet_metrics (
                timestamp, netuid, block_number, total_stake, stake_delta,
                stake_velocity, stake_acceleration, validator_count,
                top_validator_stake_pct, hhi, miner_count, emission_per_block, is_warmup
            ) VALUES (
                {_format_timestamp(data.timestamp)},
                {_normalize_int(data.netuid)},
                {_normalize_int(data.block_number)},
                {_normalize_float(data.total_stake)},
                {_normalize_float(data.stake_delta)},
                {velocity},
                {accel},
                {_normalize_int(data.validator_count)},
                {_normalize_float(data.top_validator_stake_pct)},
                {_normalize_float(data.hhi)},
                {_normalize_int(data.miner_count)},
                {_normalize_float(data.emission_per_block)},
                {_bool_to_int(data.is_warmup)}
            )
        """
        await self._execute(query)
    
    async def insert_subnet_metrics_batch(self, records: List[SubnetMetrics]) -> None:
        """Batch insert subnet metrics records."""
        if not records:
            return
        for d in records:
            await self.insert_subnet_metrics(d)
    
    async def insert_validator_weight(self, data: ValidatorWeight) -> None:
        """Insert validator weight record."""
        query = f"""
            INSERT INTO validator_weights (
                timestamp, netuid, validator_hotkey, weight, stake,
                stake_share_pct, block_number, validator_tier, hour_utc, day_of_week
            ) VALUES (
                {_format_timestamp(data.timestamp)},
                {_normalize_int(data.netuid)},
                {_escape_string(data.validator_hotkey)},
                {_normalize_float(data.weight)},
                {_normalize_float(data.stake)},
                {_normalize_float(data.stake_share_pct)},
                {_normalize_int(data.block_number)},
                {_normalize_int(data.validator_tier.value)},
                {_normalize_int(data.hour_utc)},
                {_normalize_int(data.day_of_week)}
            )
        """
        await self._execute(query)
    
    async def insert_validator_weight_batch(self, records: List[ValidatorWeight]) -> None:
        """Batch insert validator weight records."""
        if not records:
            return
        for d in records:
            await self.insert_validator_weight(d)
    
    async def insert_reward_timing(self, data: RewardTiming) -> None:
        """Insert reward timing record."""
        query = f"""
            INSERT INTO reward_timing (
                timestamp, netuid, block_number, tempo, blocks_since_last_step,
                blocks_until_next_step, estimated_next_step_time, last_step_block
            ) VALUES (
                {_format_timestamp(data.timestamp)},
                {_normalize_int(data.netuid)},
                {_normalize_int(data.block_number)},
                {_normalize_int(data.tempo)},
                {_normalize_int(data.blocks_since_last_step)},
                {_normalize_int(data.blocks_until_next_step)},
                {_format_timestamp(data.estimated_next_step_time)},
                {_normalize_int(data.last_step_block)}
            )
        """
        await self._execute(query)
    
    async def insert_network_state(self, data: NetworkState) -> None:
        """Insert network state record."""
        query = f"""
            INSERT INTO network_state (
                timestamp, block_number, total_subnets, active_subnets, total_stake,
                total_emission, average_alpha_price, median_alpha_price, total_pool_tao,
                hour_utc, day_of_week
            ) VALUES (
                {_format_timestamp(data.timestamp)},
                {_normalize_int(data.block_number)},
                {_normalize_int(data.total_subnets)},
                {_normalize_int(data.active_subnets)},
                {_normalize_float(data.total_stake)},
                {_normalize_float(data.total_emission)},
                {_normalize_float(data.average_alpha_price)},
                {_normalize_float(data.median_alpha_price)},
                {_normalize_float(data.total_pool_tao)},
                {_normalize_int(data.hour_utc)},
                {_normalize_int(data.day_of_week)}
            )
        """
        await self._execute(query)
    
    async def insert_price_momentum(self, data: PriceMomentum) -> None:
        """Insert price momentum record."""
        query = f"""
            INSERT INTO price_momentum (
                timestamp, netuid, block_number, price_current, price_5m_ago,
                price_15m_ago, price_1h_ago, momentum_5m, momentum_15m, momentum_1h,
                trend_direction
            ) VALUES (
                {_format_timestamp(data.timestamp)},
                {_normalize_int(data.netuid)},
                {_normalize_int(data.block_number)},
                {_normalize_float(data.price_current)},
                {_normalize_float(data.price_5m_ago)},
                {_normalize_float(data.price_15m_ago)},
                {_normalize_float(data.price_1h_ago)},
                {_normalize_float(data.momentum_5m)},
                {_normalize_float(data.momentum_15m)},
                {_normalize_float(data.momentum_1h)},
                {_normalize_int(data.trend_direction)}
            )
        """
        await self._execute(query)
    
    async def insert_tao_usd_price(self, data: TaoUsdPrice) -> None:
        """Insert TAO/USD price record."""
        query = f"""
            INSERT INTO tao_usd_price (
                timestamp, price_usd, volume_24h_usd, market_cap_usd, price_change_24h_pct
            ) VALUES (
                {_format_timestamp(data.timestamp)},
                {_normalize_float(data.price_usd)},
                {_normalize_float(data.volume_24h_usd)},
                {_normalize_float(data.market_cap_usd)},
                {_normalize_float(data.price_change_24h_pct)}
            )
        """
        await self._execute(query)
    
    # =========================================================================
    # EVENT TABLE INSERTS
    # =========================================================================
    
    async def insert_swap_event(self, data: SwapEvent) -> None:
        """Insert swap event."""
        query = f"""
            INSERT INTO swap_events (
                timestamp, event_id, netuid, block_number, tao_delta, alpha_delta,
                swap_tao_amount, swap_direction, price_before, price_after,
                price_impact_pct, theoretical_impact_pct, pool_tao_before, pool_tao_after,
                pool_alpha_before, pool_alpha_after, swap_pct_of_pool
            ) VALUES (
                {_format_timestamp(data.timestamp)},
                {_escape_string(data.event_id)},
                {_normalize_int(data.netuid)},
                {_normalize_int(data.block_number)},
                {_normalize_float(data.tao_delta)},
                {_normalize_float(data.alpha_delta)},
                {_normalize_float(data.swap_tao_amount)},
                {_escape_string(data.swap_direction.value)},
                {_normalize_float(data.price_before)},
                {_normalize_float(data.price_after)},
                {_normalize_float(data.price_impact_pct)},
                {_normalize_float(data.theoretical_impact_pct)},
                {_normalize_float(data.pool_tao_before)},
                {_normalize_float(data.pool_tao_after)},
                {_normalize_float(data.pool_alpha_before)},
                {_normalize_float(data.pool_alpha_after)},
                {_normalize_float(data.swap_pct_of_pool)}
            )
        """
        await self._execute(query)
    
    async def insert_alpha_stake_event(self, data: AlphaStakeEvent) -> None:
        """Insert alpha stake event."""
        query = f"""
            INSERT INTO alpha_stake_events (
                timestamp, event_id, validator_hotkey, validator_tier, validator_root_stake,
                validator_root_stake_share_pct, netuid, prev_tao_stake, prev_alpha_stake,
                new_tao_stake, new_alpha_stake, tao_stake_delta, alpha_stake_delta,
                tao_stake_delta_pct, block_number, pool_tao_reserve, pool_alpha_price,
                hour_utc, day_of_week
            ) VALUES (
                {_format_timestamp(data.timestamp)},
                {_escape_string(data.event_id)},
                {_escape_string(data.validator_hotkey)},
                {_normalize_int(data.validator_tier.value)},
                {_normalize_float(data.validator_root_stake)},
                {_normalize_float(data.validator_root_stake_share_pct)},
                {_normalize_int(data.netuid)},
                {_normalize_float(data.prev_tao_stake)},
                {_normalize_float(data.prev_alpha_stake)},
                {_normalize_float(data.new_tao_stake)},
                {_normalize_float(data.new_alpha_stake)},
                {_normalize_float(data.tao_stake_delta)},
                {_normalize_float(data.alpha_stake_delta)},
                {_normalize_float(data.tao_stake_delta_pct)},
                {_normalize_int(data.block_number)},
                {_normalize_float(data.pool_tao_reserve)},
                {_normalize_float(data.pool_alpha_price)},
                {_normalize_int(data.hour_utc)},
                {_normalize_int(data.day_of_week)}
            )
        """
        await self._execute(query)
    
    async def insert_alpha_stake_event_batch(self, records: List[AlphaStakeEvent]) -> None:
        """Batch insert alpha stake events."""
        if not records:
            return
        for d in records:
            await self.insert_alpha_stake_event(d)
    
    async def insert_whale_coordination_event(self, data: WhaleCoordinationEvent) -> None:
        """Insert whale coordination event."""
        query = f"""
            INSERT INTO whale_coordination_events (
                timestamp, event_id, netuid, block_number, coordination_type,
                whale_count, total_stake_moved, average_move_pct, whale_hotkeys,
                confidence_score, hour_utc, day_of_week
            ) VALUES (
                {_format_timestamp(data.timestamp)},
                {_escape_string(data.event_id)},
                {_normalize_int(data.netuid)},
                {_normalize_int(data.block_number)},
                {_escape_string(data.coordination_type)},
                {_normalize_int(data.whale_count)},
                {_normalize_float(data.total_stake_moved)},
                {_normalize_float(data.average_move_pct)},
                {_list_to_json(data.whale_hotkeys)},
                {_normalize_float(data.confidence_score)},
                {_normalize_int(data.hour_utc)},
                {_normalize_int(data.day_of_week)}
            )
        """
        await self._execute(query)
    
    async def insert_data_gap(self, data: DataGap) -> None:
        """Insert data gap record."""
        query = f"""
            INSERT INTO data_gaps (
                timestamp, gap_start, gap_end, gap_duration_seconds, gap_tier,
                warmup_cycles_required, affected_tables, recovery_action
            ) VALUES (
                {_format_timestamp(data.timestamp)},
                {_format_timestamp(data.gap_start)},
                {_format_timestamp(data.gap_end)},
                {_normalize_int(data.gap_duration_seconds)},
                {_normalize_int(data.gap_tier.value)},
                {_normalize_int(data.warmup_cycles_required)},
                {_list_to_json(data.affected_tables)},
                {_escape_string(data.recovery_action)}
            )
        """
        await self._execute(query)
    
    # =========================================================================
    # FLOW TRACKING INSERTS
    # =========================================================================
    
    async def insert_tao_flow_ema(self, data: TaoFlowEMA) -> None:
        """Insert TAO flow EMA record."""
        query = f"""
            INSERT INTO tao_flow_ema (
                timestamp, netuid, block_number, net_tao_flow, daily_cumulative,
                cumulative_flow_7d, flow_ema_30d, flow_ema_30d_prev, flow_trend,
                data_days, confidence_pct, ema_warning, hour_utc, day_of_week, is_warmup
            ) VALUES (
                {_format_timestamp(data.timestamp)},
                {_normalize_int(data.netuid)},
                {_normalize_int(data.block_number)},
                {_normalize_float(data.net_tao_flow)},
                {_normalize_float(data.daily_cumulative)},
                {_normalize_float(data.cumulative_flow_7d)},
                {_normalize_float(data.flow_ema_30d)},
                {_normalize_float(data.flow_ema_30d_prev)},
                {_normalize_float(data.flow_trend)},
                {_normalize_int(data.data_days)},
                {_normalize_float(data.confidence_pct)},
                {_bool_to_int(data.ema_warning)},
                {_normalize_int(data.hour_utc)},
                {_normalize_int(data.day_of_week)},
                {_bool_to_int(data.is_warmup)}
            )
        """
        await self._execute(query)
    
    # =========================================================================
    # EXTENDED TABLE INSERTS
    # =========================================================================
    
    async def insert_delegate_snapshot(self, data: DelegateSnapshot) -> None:
        """Insert delegate snapshot."""
        query = f"""
            INSERT INTO delegate_snapshots (
                timestamp, validator_hotkey, validator_coldkey, total_stake,
                nominator_count, take_rate, validator_permit, return_per_1000,
                registrations, block_number
            ) VALUES (
                {_format_timestamp(data.timestamp)},
                {_escape_string(data.validator_hotkey)},
                {_escape_string(data.validator_coldkey)},
                {_normalize_float(data.total_stake)},
                {_normalize_int(data.nominator_count)},
                {_normalize_float(data.take_rate)},
                {_bool_to_int(data.validator_permit)},
                {_normalize_float(data.return_per_1000)},
                {_list_to_json(data.registrations)},
                {_normalize_int(data.block_number)}
            )
        """
        await self._execute(query)
    
    async def insert_delegate_snapshot_batch(self, records: List[DelegateSnapshot]) -> None:
        """Batch insert delegate snapshots."""
        if not records:
            return
        for d in records:
            await self.insert_delegate_snapshot(d)
    
    async def insert_delegate_subnet_stake(self, data: DelegateSubnetStake) -> None:
        """Insert delegate subnet stake."""
        query = f"""
            INSERT INTO delegate_subnet_stakes (
                timestamp, validator_hotkey, netuid, tao_stake, alpha_stake,
                combined_stake_weight, block_number
            ) VALUES (
                {_format_timestamp(data.timestamp)},
                {_escape_string(data.validator_hotkey)},
                {_normalize_int(data.netuid)},
                {_normalize_float(data.tao_stake)},
                {_normalize_float(data.alpha_stake)},
                {_normalize_float(data.combined_stake_weight)},
                {_normalize_int(data.block_number)}
            )
        """
        await self._execute(query)
    
    async def insert_whale_position(self, data: WhalePosition) -> None:
        """Insert whale position."""
        query = f"""
            INSERT INTO whale_positions (
                timestamp, coldkey, total_staked_tao, subnet_count,
                largest_position_netuid, largest_position_tao, concentration_hhi,
                block_number
            ) VALUES (
                {_format_timestamp(data.timestamp)},
                {_escape_string(data.coldkey)},
                {_normalize_float(data.total_staked_tao)},
                {_normalize_int(data.subnet_count)},
                {_normalize_int(data.largest_position_netuid)},
                {_normalize_float(data.largest_position_tao)},
                {_normalize_float(data.concentration_hhi)},
                {_normalize_int(data.block_number)}
            )
        """
        await self._execute(query)
    
    async def insert_whale_position_change(self, data: WhalePositionChange) -> None:
        """Insert whale position change."""
        query = f"""
            INSERT INTO whale_position_changes (
                timestamp, coldkey, netuid, prev_stake, new_stake, stake_delta,
                stake_delta_pct, action, block_number
            ) VALUES (
                {_format_timestamp(data.timestamp)},
                {_escape_string(data.coldkey)},
                {_normalize_int(data.netuid)},
                {_normalize_float(data.prev_stake)},
                {_normalize_float(data.new_stake)},
                {_normalize_float(data.stake_delta)},
                {_normalize_float(data.stake_delta_pct)},
                {_escape_string(data.action)},
                {_normalize_int(data.block_number)}
            )
        """
        await self._execute(query)
    
    async def insert_subnet_performance_metrics(self, data: SubnetPerformanceMetrics) -> None:
        """Insert subnet performance metrics."""
        query = f"""
            INSERT INTO subnet_performance_metrics (
                timestamp, netuid, block_number, average_incentive, average_trust,
                average_consensus, active_validator_pct, average_dividends, emission_efficiency
            ) VALUES (
                {_format_timestamp(data.timestamp)},
                {_normalize_int(data.netuid)},
                {_normalize_int(data.block_number)},
                {_normalize_float(data.average_incentive)},
                {_normalize_float(data.average_trust)},
                {_normalize_float(data.average_consensus)},
                {_normalize_float(data.active_validator_pct)},
                {_normalize_float(data.average_dividends)},
                {_normalize_float(data.emission_efficiency)}
            )
        """
        await self._execute(query)
    
    async def insert_dividend_distribution(self, data: DividendDistribution) -> None:
        """Insert dividend distribution."""
        query = f"""
            INSERT INTO dividend_distributions (
                timestamp, netuid, block_number, total_tao_dividends,
                total_alpha_dividends, top_validator_share, gini_coefficient
            ) VALUES (
                {_format_timestamp(data.timestamp)},
                {_normalize_int(data.netuid)},
                {_normalize_int(data.block_number)},
                {_normalize_float(data.total_tao_dividends)},
                {_normalize_float(data.total_alpha_dividends)},
                {_normalize_float(data.top_validator_share)},
                {_normalize_float(data.gini_coefficient)}
            )
        """
        await self._execute(query)
    
    async def insert_validator_metadata(self, data: ValidatorMetadata) -> None:
        """Insert validator metadata."""
        query = f"""
            INSERT INTO validator_metadata (
                timestamp, validator_hotkey, validator_coldkey, registered_subnets,
                child_hotkeys, parent_hotkeys, is_multi_hotkey_operation, block_number
            ) VALUES (
                {_format_timestamp(data.timestamp)},
                {_escape_string(data.validator_hotkey)},
                {_escape_string(data.validator_coldkey)},
                {_list_to_json(data.registered_subnets)},
                {_list_to_json(data.child_hotkeys)},
                {_list_to_json(data.parent_hotkeys)},
                {_bool_to_int(data.is_multi_hotkey_operation)},
                {_normalize_int(data.block_number)}
            )
        """
        await self._execute(query)
    
    # =========================================================================
    # OBSERVABILITY TABLE INSERTS
    # =========================================================================
    
    async def insert_cycle_result(self, data) -> None:
        """Insert cycle result for observability tracking."""
        # Import locally to avoid circular imports
        from src.models.types import CycleResult
        
        failed_list_json = _list_to_json(data.failed_subnet_list)
        
        query = f"""
            INSERT INTO cycle_results (
                timestamp, cycle_number, block_number, total_subnets, successful_subnets,
                failed_subnets, cycle_duration_ms, collection_duration_ms, write_duration_ms,
                failed_subnet_list, error_summary, phase
            ) VALUES (
                {_format_timestamp(data.timestamp)},
                {_normalize_int(data.cycle_number)},
                {_normalize_int(data.block_number)},
                {_normalize_int(data.total_subnets)},
                {_normalize_int(data.successful_subnets)},
                {_normalize_int(data.failed_subnets)},
                {_normalize_float(data.cycle_duration_ms)},
                {_normalize_float(data.collection_duration_ms)},
                {_normalize_float(data.write_duration_ms)},
                {failed_list_json},
                {_escape_string(data.error_summary)},
                {_escape_string(data.phase)}
            )
        """
        await self._execute(query)