"""
External API Clients for dTAO Data Collection System.

Currently supports:
- CoinGecko API for TAO/USD price data
"""

import asyncio
from datetime import datetime, timezone
from typing import Optional

import aiohttp
import structlog

from config import config
from src.models.types import TaoUsdPrice


logger = structlog.get_logger(__name__)


class CoinGeckoClient:
    """
    Async CoinGecko API client for TAO price data.
    
    Uses the free API (no key required).
    Rate limit: ~10-30 requests/minute.
    """
    
    COIN_ID = "bittensor"
    
    def __init__(self):
        self.config = config.external
        self._session: Optional[aiohttp.ClientSession] = None
        self._logger = logger.bind(component="coingecko")
    
    async def connect(self) -> None:
        """Initialize aiohttp session."""
        timeout = aiohttp.ClientTimeout(total=self.config.request_timeout)
        self._session = aiohttp.ClientSession(
            timeout=timeout,
            headers={"Accept": "application/json"}
        )
        self._logger.info("CoinGecko client initialized")
    
    async def close(self) -> None:
        """Close aiohttp session."""
        if self._session:
            await self._session.close()
            self._logger.info("CoinGecko client closed")
    
    async def get_tao_price(self) -> Optional[TaoUsdPrice]:
        """
        Fetch current TAO/USD price data.
        
        Returns:
            TaoUsdPrice object or None on failure
        """
        url = f"{self.config.coingecko_api_url}/coins/{self.COIN_ID}"
        params = {
            "localization": "false",
            "tickers": "false",
            "community_data": "false",
            "developer_data": "false",
            "sparkline": "false",
        }
        
        try:
            async with self._session.get(url, params=params) as response:
                if response.status != 200:
                    self._logger.warning(
                        "CoinGecko API error",
                        status=response.status,
                        reason=response.reason
                    )
                    return None
                
                data = await response.json()
                market_data = data.get("market_data", {})
                
                price = TaoUsdPrice(
                    timestamp=datetime.now(timezone.utc),
                    price_usd=float(market_data.get("current_price", {}).get("usd", 0)),
                    volume_24h_usd=float(market_data.get("total_volume", {}).get("usd", 0)),
                    market_cap_usd=float(market_data.get("market_cap", {}).get("usd", 0)),
                    price_change_24h_pct=float(market_data.get("price_change_percentage_24h", 0)),
                )
                
                self._logger.debug(
                    "Fetched TAO price",
                    price_usd=price.price_usd,
                    change_24h=price.price_change_24h_pct
                )
                
                return price
                
        except asyncio.TimeoutError:
            self._logger.warning("CoinGecko request timeout")
            return None
        except aiohttp.ClientError as e:
            self._logger.warning("CoinGecko client error", error=str(e))
            return None
        except Exception as e:
            self._logger.error("CoinGecko unexpected error", error=str(e))
            return None
    
    async def get_simple_price(self) -> Optional[float]:
        """
        Fetch just the TAO/USD price (simpler endpoint).
        
        Returns:
            Price as float or None on failure
        """
        url = f"{self.config.coingecko_api_url}/simple/price"
        params = {
            "ids": self.COIN_ID,
            "vs_currencies": "usd",
        }
        
        try:
            async with self._session.get(url, params=params) as response:
                if response.status != 200:
                    return None
                
                data = await response.json()
                return float(data.get(self.COIN_ID, {}).get("usd", 0))
                
        except Exception as e:
            self._logger.warning("Simple price fetch failed", error=str(e))
            return None





