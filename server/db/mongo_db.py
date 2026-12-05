import asyncio

from pymongo import AsyncMongoClient
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.errors import AutoReconnect, PyMongoError, ServerSelectionTimeoutError

from server.api.exceptions import DatabaseException
from server.api.models import SuccessResponse
from server.modules.telegram.telegram import Telegram
from server.utils.logger import log


class MongoDB:
    def __init__(
        self,
        uri: str,
        db_name: str,
        retries: int = 5,
        backoff: float = 1.0,
        tlsCAFile: str | None = None,
    ) -> None:
        self._uri = uri
        self._db_name = db_name
        self._retries = retries
        self._backoff = backoff
        self._tlsCAFile = tlsCAFile

        self._client: AsyncMongoClient | None = None
        self._db: AsyncDatabase | None = None

    @property
    def db(self) -> AsyncDatabase:
        if self._db is None:
            log.info("[MongoDB.db] ❌ Database connection is not established")
            raise DatabaseException()
        return self._db

    async def _connect(self) -> None:
        attempt = 0
        while attempt < self._retries:
            try:
                self._client = AsyncMongoClient(
                    self._uri,
                    tlsCAFile=self._tlsCAFile,
                    serverSelectionTimeoutMS=2000,
                )
                self._db = self._client[self._db_name]

                # async ping
                await self._db.command("ping")

                # Get MongoDB server version
                build_info = await self.db.command("buildInfo")
                version = build_info["version"]

                log.info(
                    f"✅ MongoDB connected → `{self._db_name}` | Version: {version}"
                )
                return

            except (ServerSelectionTimeoutError, AutoReconnect, PyMongoError) as e:
                attempt += 1
                wait_time = self._backoff * (2 ** (attempt - 1))
                log.info(
                    f"⚠️ Mongo attempt {attempt}/{self._retries} failed: {e}. "
                    f"Retrying in {wait_time:.1f}s..."
                )
                self._client = None
                self._db = None
                await asyncio.sleep(wait_time)

        msg = "[MongoDB._connect] ❌ Could not connect to database after multiple attempts, check fast"
        log.error(msg)
        await Telegram.send_message(msg)
        raise DatabaseException()

    async def ensure_connection(self) -> dict:
        if self._db is None:
            await self._connect()
            return SuccessResponse(message="✅ MongoDB connected").model_dump()
        return SuccessResponse(message="✅ MongoDB connection is alive").model_dump()

    async def close(self) -> None:
        if self._client:
            await self._client.close()
            log.info("❌ MongoDB connection closed")
            self._client = None
            self._db = None
