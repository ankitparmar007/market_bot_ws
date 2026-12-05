import asyncio

import clickhouse_connect
from clickhouse_connect.driver import AsyncClient

from server.api.exceptions import DatabaseException
from server.api.models import SuccessResponse
from server.modules.telegram.telegram import Telegram
from server.utils.logger import log


class ClickHouseDB:
    def __init__(
        self,
        host: str,
        port: int,
        username: str,
        password: str,
        database: str,
        retries: int = 5,
        backoff: float = 1.0,
    ) -> None:

        self._host = host
        self._port = port
        self._username = username
        self._password = password
        self._database = database

        self._retries = retries
        self._backoff = backoff

        self._client: AsyncClient | None = None

    # ---------------------------------------------------------
    # CLIENT PROPERTY
    # ---------------------------------------------------------

    @property
    def client(self) -> AsyncClient:

        if self._client is None:
            log.error("[ClickHouse.client] ❌ connection not established")
            raise DatabaseException()

        return self._client

    # ---------------------------------------------------------
    # CONNECT
    # ---------------------------------------------------------

    async def _connect(self) -> None:

        attempt = 0

        while attempt < self._retries:
            try:
                self._client = await clickhouse_connect.get_async_client(
                    host=self._host,
                    port=self._port,
                    username=self._username,
                    password=self._password,
                    database=self._database,
                )

                # verify connection
                result = await self._client.ping()

                if result:
                    version = await self._client.query("SELECT version()")

                    server_version = version.result_rows[0][0]

                    log.info(
                        f"✅ ClickHouse connected → `{self._database}` "
                        f"| Version: {server_version}"
                    )
                    return
                else:
                    raise DatabaseException("Ping failed")
            except Exception as e:
                attempt += 1
                wait_time = self._backoff * (2 ** (attempt - 1))

                log.warning(
                    f"⚠️ ClickHouse attempt {attempt}/{self._retries} failed: {e}. "
                    f"Retrying in {wait_time:.1f}s..."
                )

                self._client = None

                await asyncio.sleep(wait_time)

        msg = "[ClickHouse._connect] ❌ Could not connect after multiple attempts check fast"
        log.error(msg)
        await Telegram.send_message(msg)
        raise DatabaseException()

    # ---------------------------------------------------------
    # ENSURE CONNECTION
    # ---------------------------------------------------------

    async def ensure_connection(self) -> dict:

        if self._client is None:
            await self._connect()

            return SuccessResponse(message="✅ ClickHouse connected").model_dump()

        return SuccessResponse(message="✅ ClickHouse connection is alive").model_dump()

    # ---------------------------------------------------------
    # CLOSE
    # ---------------------------------------------------------

    async def close(self) -> None:

        if self._client:
            await self._client.close()

            log.info("❌ ClickHouse connection closed")

            self._client = None
