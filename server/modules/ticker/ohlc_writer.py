import asyncio
from asyncio import Queue

from server.db.tables import Tables
from server.modules.telegram.telegram import Telegram
from server.modules.ticker.models import OhlcModel
from server.utils.logger import log


class OhlcWriter:
    def __init__(self):

        # symbol -> last queued candle
        self.symbol_state: dict[str, OhlcModel | None] = {}

        self.write_queue: Queue[OhlcModel | None] = Queue(maxsize=100000)

        self.rows: list[OhlcModel] = []

        # seconds to wait so candles from the same burst share one insert
        self.LINGER = 1.0

        self.writer_task = asyncio.create_task(self.db_writer())

        log.info(f"[{self.__class__.__name__}] initialized")

    # ==========================================================
    # FLUSH
    # ==========================================================

    async def flush_batch(self):

        if not self.rows:
            return

        try:
            rows = [
                (
                    doc.symbol,
                    doc.timestamp,
                    doc.open,
                    doc.high,
                    doc.low,
                    doc.close,
                    doc.volume,
                    doc.oi,
                )
                for doc in self.rows
            ]

            await Tables.intraday_history.insert(
                rows=rows,
                column_names=[
                    "symbol",
                    "timestamp",
                    "open",
                    "high",
                    "low",
                    "close",
                    "volume",
                    "oi",
                ],
            )

            self.rows.clear()

        except Exception as e:
            log.error(
                f"[{self.__class__.__name__}.flush_batch] Batch insert failed: {e}"
            )

    # ==========================================================
    # DB WRITER
    # ==========================================================

    async def db_writer(self):
        msg = f"[{self.__class__.__name__}.db_writer] started"
        log.info(msg)
        await Telegram.send_message(msg)

        running = True

        while running:
            doc = await self.write_queue.get()

            if doc is not None:
                self.rows.append(doc)
                await asyncio.sleep(self.LINGER)
            else:
                running = False

            # take everything that is already waiting
            while not self.write_queue.empty():
                doc = self.write_queue.get_nowait()

                if doc is None:
                    running = False
                else:
                    self.rows.append(doc)

            await self.flush_batch()

        msg = f"[{self.__class__.__name__}.db_writer] stopped"
        log.info(msg)
        await Telegram.send_message(msg)

    # ==========================================================
    # PROCESS OHLC
    # ==========================================================

    def process_ohlc(self, candle: OhlcModel):

        last_candle = self.symbol_state.get(candle.symbol)

        # Ignore duplicate or older candles.
        if last_candle is not None and candle.timestamp <= last_candle.timestamp:
            return

        try:
            self.write_queue.put_nowait(candle)
            self.symbol_state[candle.symbol] = candle

            log.debug(
                f"[{self.__class__.__name__}.process_ohlc] "
                f"Queued new candle: {candle.symbol} {candle.timestamp}"
            )

        except asyncio.QueueFull:
            log.error(
                f"[{self.__class__.__name__}.process_ohlc] "
                f"Queue full, dropping candle: {candle.symbol}"
            )

    # ==========================================================
    # DISPOSE
    # ==========================================================

    async def dispose(self):
        msg = f"[{self.__class__.__name__}.dispose] started"
        log.info(msg)
        await Telegram.send_message(msg)

        # None tells db_writer to flush what is left and exit, so an
        # insert that is already running is never cancelled halfway.
        await self.write_queue.put(None)
        await self.writer_task

        msg = f"[{self.__class__.__name__}.dispose] stopped"
        log.info(msg)
        await Telegram.send_message(msg)

    # ==========================================================
