from datetime import date

from pydantic import BaseModel, Field, field_serializer

from server.utils.is_dt import IndianDateTime


class MarketData(BaseModel):
    ltp: float = 0.0
    volume: int = 0
    oi: float = 0.0
    close_price: float = 0.0
    bid_price: float = 0.0
    bid_qty: int = 0
    ask_price: float = 0.0
    ask_qty: int = 0
    prev_oi: float = 0.0


class OptionOiSignal(BaseModel):
    timestamp: str = Field(default_factory=IndianDateTime.now_preety_isoformat)
    call_pct: float = 0.0
    put_pct: float = 0.0
    symbol: str
    signal: str


class OptionData(BaseModel):
    instrument_key: str
    market_data: MarketData


class OptionChain(BaseModel):
    created_at: str = Field(default_factory=IndianDateTime.now_isoformat)
    expiry: str
    pcr: float = 0.0
    strike_price: float
    underlying_key: str
    underlying_spot_price: float
    call_options: OptionData
    put_options: OptionData


class ContractModel(BaseModel):
    name: str
    expiry: date
    exchange: str
    underlying_symbol: str
    underlying_key: str
    instrument_key: str
    trading_symbol: str
    instrument_type: str
    lot_size: int
    tick_size: int
    strike_price: float

    @field_serializer("expiry")
    def serialize_expiry(self, expiry: date):
        return expiry.isoformat()


class OIChangesModel(BaseModel):
    call_oi_change: float = 0.0
    put_oi_change: float = 0.0
    call_oi_change_percent: float = 0.0
    put_oi_change_percent: float = 0.0
    net_oi_change_percent: float = 0.0
    all_strikes_prev_pcr: float = 0.0
    all_strikes_current_pcr: float = 0.0
    all_strikes_pcr_percentage_change: float = 0.0
    updated_at: str = Field(default_factory=IndianDateTime.now_isoformat)
