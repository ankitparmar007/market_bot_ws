from datetime import datetime

from pydantic import BaseModel


class TOHLCVOIModel(BaseModel):
    timestamp: datetime
    open: float = 0.0
    high: float = 0.0
    low: float = 0.0
    close: float = 0.0
    volume: int = 0
    oi: int = 0


class StockModel(BaseModel):
    symbol: str
    sector: list[int]
    instrument_key: str
    average_volume: float
    avg_negative_change: float
    avg_positive_change: float
    ohlc_1d_ago: TOHLCVOIModel
    ohlc: TOHLCVOIModel
