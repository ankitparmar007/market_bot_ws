import asyncio
import json
import uuid
from asyncio import Task
from datetime import time

import websockets

import server.modules.ticker.marketfeed_pb2 as pb
from server.modules.telegram.telegram import Telegram
from server.modules.ticker.models import OhlcModel
from server.modules.ticker.ohlc_writer import OhlcWriter
from server.modules.token.enums import Developer
from server.modules.token.repository import TokenRepository
from server.modules.upstox.services import UpstoxServices
from server.utils.is_dt import IndianDateTime
from server.utils.logger import log


class IndexOptionTicker:
    ohlc_writer: OhlcWriter
    ws_task: Task | None = None

    retry_count = 3
    URL = "wss://api.upstox.com/v3/feed/market-data-feed"

    @staticmethod
    def extract_i1_ohlc_market(
        market_ff: pb.MarketFullFeed, symbol: str, oi: int
    ) -> OhlcModel | None:

        ohlc_list = market_ff.marketOHLC.ohlc

        for candle in ohlc_list:
            if candle.interval == "I1":
                return OhlcModel(
                    symbol=symbol,
                    timestamp=IndianDateTime.from_timestamp(candle.ts),
                    open=candle.open,
                    high=candle.high,
                    low=candle.low,
                    close=candle.close,
                    volume=candle.vol,
                    oi=oi,
                )

        return None

    @staticmethod
    def extract_i1_ohlc_index(
        index_ff: pb.IndexFullFeed, symbol: str
    ) -> OhlcModel | None:

        ohlc_list = index_ff.marketOHLC.ohlc

        for candle in ohlc_list:
            if candle.interval == "I1":
                return OhlcModel(
                    symbol=symbol,
                    timestamp=IndianDateTime.from_timestamp(candle.ts),
                    open=candle.open,
                    high=candle.high,
                    low=candle.low,
                    close=candle.close,
                    volume=candle.vol,
                )

        return None

    # -----------------------------------------
    # WebSocket Listener
    # -----------------------------------------
    @classmethod
    async def run_ws(cls):

        AUTH_TOKEN = await TokenRepository.get_token(Developer.ANKIT)
        headers = {"Authorization": f"Bearer {AUTH_TOKEN}"}

        # indices = [
        #     {"name": "BankNifty", "instrument_key": "NSE_INDEX|Nifty Bank"},
        #     {"name": "Nifty50", "instrument_key": "NSE_INDEX|Nifty 50"},
        #     {"name": "Sensex", "instrument_key": "BSE_INDEX|SENSEX"},
        # ]
        indices_instrument_keys = [
            "NSE_INDEX|Nifty Bank",
            "NSE_INDEX|Nifty 50",
            "BSE_INDEX|SENSEX",
        ]

        instrument_to_symbol: dict[str, str] = {
            # "NSE_FO|43989": "NIFTY 25000 CE 05 JAN 27",
            # "NSE_FO|43990": "NIFTY 25000 PE 05 JAN 27",
            # "NSE_FO|43987": "NIFTY 24950 CE 05 JAN 27",
            # "NSE_FO|43988": "NIFTY 24950 PE 05 JAN 27",
            # "NSE_FO|43985": "NIFTY 24900 CE 05 JAN 27",
            # "NSE_FO|43986": "NIFTY 24900 PE 05 JAN 27",
            # "MCX_FO|578779": "GOLDM FUT 05 JAN 27",
            # "MCX_FO|564620": "SILVERM FUT 26 FEB 27",
            "NSE_INDEX|Nifty 50": "Nifty50",
            "NSE_INDEX|Nifty Bank": "BankNifty",
            "NSE_INDEX|SENSEX": "Sensex"
        }

        # instrument_to_symbol.clear()

        for instrument_key in indices_instrument_keys:
            contracts = await UpstoxServices.option_contract(instrument_key)
            contract = contracts[0] if contracts else None
            if not contract:
                continue
            option_chain = await UpstoxServices.option_chain(
                instrument_key=instrument_key,
                expiry_date=contract.expiry,
                developer=Developer.ANKIT,
            )
            underlying_spot_price = (
                option_chain[0].underlying_spot_price if option_chain else None
            )
            if not underlying_spot_price:
                continue

            delta = underlying_spot_price * 6 / 100
            lower_bound, upper_bound = (
                underlying_spot_price - delta,
                underlying_spot_price + delta,
            )

            filtered_strikes = [
                s for s in option_chain if lower_bound < s.strike_price < upper_bound
            ]

            first_strike = filtered_strikes[0] if filtered_strikes else None
            last_strike = filtered_strikes[-1] if filtered_strikes else None

            msg = f"Index: {instrument_key}, Spot Price: {underlying_spot_price}, Lower Bound: {lower_bound}, Upper Bound: {upper_bound} Filtered Strikes: {first_strike.strike_price if first_strike else 'N/A'} - {last_strike.strike_price if last_strike else 'N/A'} Total Strikes: {len(filtered_strikes)}"

            await Telegram.send_message(msg)

            log.info(msg)

            for strike in filtered_strikes:
                instrument_to_symbol[strike.call_options.instrument_key] = (
                    f"{contract.underlying_symbol} {strike.strike_price} CE {strike.expiry}"
                )
                instrument_to_symbol[strike.put_options.instrument_key] = (
                    f"{contract.underlying_symbol} {strike.strike_price} PE {strike.expiry}"
                )

        instrumentKeys = list(instrument_to_symbol.keys())

        # https://www.nseindia.com/static/market-data/market-timings
        # Block Deal session 1 Open 	        08:45 hrs -- Start
        # Trade Modification cut-off time * 	16:15 hrs -- End
        MARKET_START = time(9, 00)
        MARKET_END = time(16, 00)
        # MARKET_END = time(23, 59)

        today = IndianDateTime.now().date()

        async with websockets.connect(
            cls.URL,
            additional_headers=headers,
            ping_interval=20,
            ping_timeout=10,
        ) as ws:
            payload = {
                "guid": str(uuid.uuid4()),
                "method": "sub",
                "data": {
                    "mode": "full",
                    "instrumentKeys": instrumentKeys,
                },
            }

            await ws.send(json.dumps(payload).encode())

            msg = f"Upstox WS connected. {len(instrumentKeys)} instruments subscribed. date: {today}, time: {IndianDateTime.now().time()}"

            log.info(msg)

            await Telegram.send_message(msg)

            obj = pb.FeedResponse()

            INITIAL = pb.Type.initial_feed
            LIVE = pb.Type.live_feed

            while True:
                message = await ws.recv()

                if not isinstance(message, bytes):
                    continue

                obj.Clear()

                try:
                    obj.ParseFromString(message)
                except Exception:
                    log.warning("obj.ParseFromString failed")
                    continue

                if obj.type != INITIAL and obj.type != LIVE:
                    continue

                feeds = obj.feeds

                for instrument_key, feed in feeds.items():
                    symbol = instrument_to_symbol.get(instrument_key)
                    if symbol is None:
                        continue

                    if feed.WhichOneof("FeedUnion") != "fullFeed":
                        continue

                    full_feed = feed.fullFeed

                    feed_type = full_feed.WhichOneof("FullFeedUnion")

                    if feed_type == "marketFF":
                        marketFF = full_feed.marketFF
                        ltpc = marketFF.ltpc
                        ltt = ltpc.ltt

                        if ltt == 0:
                            continue

                        timestamp = IndianDateTime.from_timestamp(ltt)

                        if timestamp.date() != today or not (
                            MARKET_START <= timestamp.time() <= MARKET_END
                        ):
                            continue

                        # ltp = ltpc.ltp
                        # vtt = marketFF.vtt
                        oi = int(marketFF.oi)

                        # ohlc ticker
                        candle = cls.extract_i1_ohlc_market(
                            marketFF, symbol=symbol, oi=oi
                        )
                        if candle:
                            cls.ohlc_writer.process_ohlc(candle=candle)

                    elif feed_type == "indexFF":
                        indexFF = full_feed.indexFF
                        candle = cls.extract_i1_ohlc_index(indexFF, symbol=symbol)
                        if candle:
                            cls.ohlc_writer.process_ohlc(candle=candle)

    @classmethod
    async def _run_supervisor(cls):

        retry = 0
        base_backoff = 1

        while retry < cls.retry_count:
            try:
                await cls.run_ws()
                retry = 0  # reset if success
            except Exception as e:
                retry += 1
                backoff = base_backoff * (2**retry)

                log.error(f"[{__class__.__name__}] crashed: {e}")

                msg = f"[{__class__.__name__}]\n{e}\nRetry {retry}/{cls.retry_count} in {backoff} seconds..."

                await Telegram.send_message(msg)

                await asyncio.sleep(backoff)

        await Telegram.send_message(
            f"[{__class__.__name__}] Max WS retries reached. Stopping... Please start manually after fixing the issue."
        )

        await cls.stop()

    # -----------------------------------------
    # Start
    # -----------------------------------------
    @classmethod
    async def start(cls):

        if cls.ws_task and not cls.ws_task.done():
            msg = __class__.__name__ + " is already running."
            log.info(msg)
            await Telegram.send_message(msg)
            return

        cls.ohlc_writer = OhlcWriter()
        cls.ws_task = asyncio.create_task(cls._run_supervisor())

        msg = __class__.__name__ + " started"
        await Telegram.send_message(msg)

    # -----------------------------------------
    # Stop
    # -----------------------------------------
    @classmethod
    async def stop(cls):

        if cls.ws_task:
            # the supervisor calls stop() itself after max retries,
            # and a task cannot await itself
            if cls.ws_task is not asyncio.current_task():
                cls.ws_task.cancel()
                try:
                    await cls.ws_task
                except asyncio.CancelledError:
                    pass
            await cls.ohlc_writer.dispose()
            cls.ws_task = None
            msg = __class__.__name__ + " stopped cleanly."
            await Telegram.send_message(msg)
        else:
            msg = __class__.__name__ + " is already stopped."
            await Telegram.send_message(msg)

    # -----------------------------------------
    # Status
    # -----------------------------------------
    @classmethod
    async def status(cls):
        if cls.ws_task and not cls.ws_task.done():
            msg = __class__.__name__ + " running."
            await Telegram.send_message(msg)

        else:
            msg = __class__.__name__ + " not running."
            await Telegram.send_message(msg)
