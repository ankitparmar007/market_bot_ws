from enum import Enum


class TGCommands(Enum):
    # Get available commands
    START = "/start"
    # Start Websocket
    START_VOLUME_DELTA_TICKER = "/vdt_start"
    # Stop Websocket
    STOP_VOLUME_DELTA_TICKER = "/vdt_stop"
    # Status of Websocket
    VOLUME_DELTA_TICKER_STATUS = "/vdt_status"

    # Start Index Option Ticker
    START_INDEX_OPTION_TICKER = "/iop_start"
    # Stop Index Option Ticker
    STOP_INDEX_OPTION_TICKER = "/iop_stop"
    # Status of index option ticker
    INDEX_OPTION_TICKER_STATUS = "/iop_status"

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
