import asyncio
from asyncio import Task

from config import Config
from server.api import api_client
from server.db import clickhouse_client, mongodb_client
from server.modules.options.update_option_chain import OptionServices
from server.modules.r_factor.r_factor_updater import RFactor
from server.modules.telegram.commands import TGCommands
from server.modules.telegram.telegram import Telegram
from server.modules.ticker.index_option_ticker import IndexOptionTicker
from server.modules.ticker.volume_delta_ticker import VolumeDeltaTicker
from server.modules.token.repository import TokenRepository
from server.utils.logger import log
from server.utils.scheduler import Scheduler

# ==========================================================
# MAIN
# ==========================================================

listen_messages: Task | None = None
update_r_factor_task: Task | None = None
update_oi_task: Task | None = None


async def telegram_message_task_func(text: str):
    global update_r_factor_task, update_oi_task
    log.info("TG message received: " + text)
    if text.lower() == TGCommands.START_VOLUME_DELTA_TICKER.value:
        await VolumeDeltaTicker.start()

    elif text.lower() == TGCommands.STOP_VOLUME_DELTA_TICKER.value:
        await VolumeDeltaTicker.stop()

    elif text.lower() == TGCommands.VOLUME_DELTA_TICKER_STATUS.value:
        await VolumeDeltaTicker.status()

    elif text.lower() == TGCommands.START_INDEX_OPTION_TICKER.value:
        await IndexOptionTicker.start()

    elif text.lower() == TGCommands.STOP_INDEX_OPTION_TICKER.value:
        await IndexOptionTicker.stop()

    elif text.lower() == TGCommands.INDEX_OPTION_TICKER_STATUS.value:
        await IndexOptionTicker.status()

    elif text.lower() == TGCommands.START_UPDATE_R_FACTOR.value:
        if update_r_factor_task and not update_r_factor_task.done():
            await Telegram.send_message("update_r_factor_task is already running.")
        else:
            await Telegram.send_message("Starting update_r_factor_task...")
            update_r_factor_task = asyncio.create_task(
                Scheduler.run_every_n_minutes(
                    minutes=1,
                    target_second=5,
                    task=RFactor.update_r_factor,
                ),
                name="update_r_factor_task",
            )

    elif text.lower() == TGCommands.STOP_UPDATE_R_FACTOR.value:
        if update_r_factor_task and not update_r_factor_task.done():
            await Telegram.send_message("Stopping update_r_factor_task...")
            update_r_factor_task.cancel()
            update_r_factor_task = None
            await Telegram.send_message("update_r_factor_task stopped.")
        else:
            await Telegram.send_message("update_r_factor_task is not running.")

    elif text.lower() == TGCommands.START_UPDATE_OI.value:
        if update_oi_task and not update_oi_task.done():
            await Telegram.send_message("update_oi_task is already running.")
        else:
            await Telegram.send_message("Starting update_oi_task...")
            update_oi_task = asyncio.create_task(
                Scheduler.run_every_n_minutes(
                    minutes=4,
                    target_second=10,
                    task=OptionServices.update_option_chain_and_oi,
                ),
                name="update_oi_task",
            )

    elif text.lower() == TGCommands.STOP_UPDATE_OI.value:
        if update_oi_task and not update_oi_task.done():
            await Telegram.send_message("Stopping update_oi_task...")
            update_oi_task.cancel()
            update_oi_task = None
            await Telegram.send_message("update_oi_task stopped.")
        else:
            await Telegram.send_message("update_oi_task is not running.")

    elif text.lower() == TGCommands.REFRESH_TOKEN.value:
        await TokenRepository.refresh_cached_token()
        await Telegram.send_message("Tokens refreshed in cache.")

    elif text.lower() == TGCommands.START.value:
        lines = [f"📌 *Available Commands: {Config.VERSION}*"]
        for cmd in TGCommands:
            lines.append(f"{cmd.value}  —  {cmd.name.replace('_', ' ').title()}")
        message = "\n\n".join(lines)
        await Telegram.send_message(message)


async def main():
    global listen_messages
    try:
        await api_client.start()
        await mongodb_client.ensure_connection()
        await clickhouse_client.ensure_connection()
        await Telegram.start()
        Telegram.set_message_callback(telegram_message_task_func)
        listen_messages = asyncio.create_task(
            Telegram.listen_messages(), name="listen_messages"
        )

        await asyncio.Event().wait()

    except asyncio.CancelledError:
        log.warning("Main task cancelled")
        try:
            await Telegram.send_message("🛑 Market bot shutting down")
        except Exception as e:
            log.error(f"main error {e}")

    finally:
        log.info("Shutting down services...")

        for task in [update_r_factor_task, update_oi_task, listen_messages]:
            if task and not task.done():
                task.cancel()
                log.info(
                    f"{task.get_name()} - done={task.done()} - cancelled={task.cancelled()}"
                )
                try:
                    await task
                except asyncio.CancelledError:
                    pass

        await api_client.close()
        await mongodb_client.close()
        await clickhouse_client.close()
        # await mongodb_ticks_client.close()
        await Telegram.close()

        log.info("Cleanup completed")

    log.info("Main loop exited!!!")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.warning("Exiting...")


# if __name__ == "__main__":
#     count = 1
#     while True:
#         try:
#             asyncio.run(main())
#         except KeyboardInterrupt:
#             log.warning("Exiting...")
#             break
#         except Exception as e:
#             log.error(f"Main loop error: {e}, restarting... attempt #{count}")
#             if count >= 5:
#                 log.error("Max main loop retries reached, exiting.")
#                 break
#             time.sleep(2**count)  # exponential backoff before restart
#             count += 1
