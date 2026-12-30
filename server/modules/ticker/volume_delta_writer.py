import asyncio
from asyncio import Queue
from datetime import datetime

from server.db.tables import Tables
from server.modules.telegram.telegram import Telegram
from server.modules.ticker.models import Direction, VolumeDeltaModel, VolumeDetailModel
from server.utils.logger import log


class VolumeDeltaWriter:
    def __init__(self):

        self.symbols_state: dict[str, VolumeDetailModel] = {}

        self.write_queue: Queue[VolumeDeltaModel] = Queue(maxsize=100000)

        self.rows: list[VolumeDeltaModel] = []

        self.BATCH_SIZE = 100

        self.FLUSH_TIMEOUT = 5

        self.writer_task = asyncio.create_task(self.db_writer())

        log.info(f"[{__class__.__name__}] created")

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
                    doc.buy,
                    doc.sell,
                    doc.total,
                    doc.delta,
                )
                for doc in self.rows
            ]

            await Tables.volume_history.insert(
                rows=rows,
                column_names=[
                    "symbol",
                    "timestamp",
                    "buy",
                    "sell",
                    "total",
                    "delta",
                ],
            )

            self.rows.clear()

        except Exception as e:
            log.error(f"[{__class__.__name__}.flush_batch] insert failed: {e}")

    # ==========================================================
    # DB WRITER
    # ==========================================================

    async def db_writer(self):
        msg = f"[{__class__.__name__}.db_writer] started"
        log.info(msg)
        await Telegram.send_message(msg)
        try:
            while True:
                try:
                    doc = await asyncio.wait_for(
                        self.write_queue.get(), timeout=self.FLUSH_TIMEOUT
                    )

                    self.rows.append(doc)

                    if len(self.rows) >= self.BATCH_SIZE:
                        await self.flush_batch()

                except TimeoutError:
                    # timeout → flush partial batch
                    await self.flush_batch()

        except asyncio.CancelledError:
            while not self.write_queue.empty():
                doc = await self.write_queue.get()
                self.rows.append(doc)

            await self.flush_batch()
            msg = f"[{__class__.__name__}.db_writer] stopped and flushed all docs"
            log.info(msg)
            await Telegram.send_message(msg)

    # ==========================================================
    # DIRECTION
    # ==========================================================

    def get_direction(self, state: VolumeDetailModel, ltp: float) -> Direction:

        if ltp > state.ltp:
            state.direction = Direction.buy

        elif ltp < state.ltp:
            state.direction = Direction.sell

        return state.direction

    # ==========================================================
    # PROCESS TICK
    # ==========================================================

    def process_tick(self, symbol: str, ltp: float, ltt: datetime, vtt: int):

        state = self.symbols_state.get(symbol)

        if state is None:
            state = VolumeDetailModel(symbol=symbol, ltt=ltt, vtt=vtt, ltp=ltp)
            self.symbols_state[symbol] = state
            return

        if state.ltp == ltp and state.ltt == ltt and state.vtt == vtt:
            return

        vol_delta = 0

        vol_delta = vtt - state.vtt
        vol_delta = max(vol_delta, 0)

        if ltt.minute != state.ltt.minute:
            ts_minute = state.ltt.replace(second=0, microsecond=0)

            try:
                self.write_queue.put_nowait(
                    VolumeDeltaModel(
                        timestamp=ts_minute,
                        symbol=symbol,
                        buy=state.minute_buy_vol,
                        sell=state.minute_sell_vol,
                        total=state.minute_total_vol,
                        delta=state.minute_buy_vol - state.minute_sell_vol,
                    )
                )

            except asyncio.QueueFull:
                msg = f"[{__class__.__name__}.process_tick] queue full, dropping tick"
                log.info(msg)

            state.minute_buy_vol = 0
            state.minute_sell_vol = 0
            state.minute_total_vol = 0

        if vol_delta > 0:
            direction = self.get_direction(state, ltp)

            if direction == Direction.buy:
                state.minute_buy_vol += vol_delta

            elif direction == Direction.sell:
                state.minute_sell_vol += vol_delta

            state.minute_total_vol += vol_delta

        state.ltt = ltt
        state.vtt = vtt
        state.ltp = ltp

    # ==========================================================
    # DISPOSE
    # ==========================================================

    async def dispose(self):
        msg = f"[{__class__.__name__}.dispose] started"
        log.info(msg)
        await Telegram.send_message(msg)

        for symbol, state in self.symbols_state.items():
            ts_minute = state.ltt.replace(second=0, microsecond=0)

            try:
                self.write_queue.put_nowait(
                    VolumeDeltaModel(
                        timestamp=ts_minute,
                        symbol=symbol,
                        buy=state.minute_buy_vol,
                        sell=state.minute_sell_vol,
                        total=state.minute_total_vol,
                        delta=state.minute_buy_vol - state.minute_sell_vol,
                    )
                )

            except asyncio.QueueFull:
                msg = f"[{__class__.__name__}.dispose] queue full"
                log.info(msg)
                await Telegram.send_message(msg)

        self.writer_task.cancel()

        try:
            await self.writer_task
        except asyncio.CancelledError:
            pass

        msg = f"[{__class__.__name__}.dispose] stopped"
        log.info(msg)
        await Telegram.send_message(msg)
