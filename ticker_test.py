# import asyncio

# from server.api import api_client
# from server.db import clickhouse_client, mongodb_client
# from server.modules.ticker.index_option_ticker import IndexOptionTicker
# from server.utils.logger import log


# async def main():
#     await mongodb_client.ensure_connection()
#     # await api_client.start()
#     # await mongodb_ticks_client.ensure_connection()
#     await clickhouse_client.ensure_connection()

#     ticker = IndexOptionTicker()

#     try:
#         await ticker.start()

#         await asyncio.Event().wait()

#     except asyncio.CancelledError:
#         log.warning("Main task cancelled")

#     finally:
#         await ticker.stop()
#         log.info("Shutting down services...")

#     await mongodb_client.close()
#     # await api_client.close()
#     await clickhouse_client.close()

#     log.info("Cleanup completed")


# if __name__ == "__main__":
#     try:
#         asyncio.run(main())
#     except KeyboardInterrupt:
#         log.warning("Exiting...")
