from enum import Enum


class TGCommands(Enum):
    # Get available commands
    START = "/start"
    # Start Websocket
    START_VOLUME_DELTA_TICKER = "/start_volume_delta_ticker"
    # Stop Websocket
    STOP_VOLUME_DELTA_TICKER = "/stop_volume_delta_ticker"
    # Status of Websocket
    VOLUME_DELTA_TICKER_STATUS = "/volume_delta_ticker_status"

    # Start Index Option Ticker
    START_INDEX_OPTION_TICKER = "/start_index_option_ticker"
    # Stop Index Option Ticker
    STOP_INDEX_OPTION_TICKER = "/stop_index_option_ticker"
    # Status of index option ticker
    INDEX_OPTION_TICKER_STATUS = "/index_option_ticker_status"

    # Start update_r_factor_loop
    START_UPDATE_R_FACTOR = "/start_update_r_factor"
    # Stop update_r_factor_loop
    STOP_UPDATE_R_FACTOR = "/stop_update_r_factor"
    # Start update_oi_loop
    START_UPDATE_OI = "/start_update_oi"
    # Stop update_oi_loop
    STOP_UPDATE_OI = "/stop_update_oi"
    # Refresh Token
    REFRESH_TOKEN = "/refresh_token"
