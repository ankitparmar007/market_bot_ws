from telethon import TelegramClient
from telethon import events
from config import Config
from server.utils.logger import log
# from server.api import api_client


class Telegram:
    _client: TelegramClient | None = None
    _message_callback = None

    @classmethod
    async def start(cls):
        if cls._client:
            return  # already started
        
        # response = await api_client.get_json("https://proxy.webshare.io/api/v2/proxy/list/?mode=direct", headers={"Authorization": "Token n6sse0iy4z2rdch9t3heyi8sgd1aucxg8ylpssc2"})
        # proxies = response.get("results", [])

        # _proxy = (
        #         'HTTP',
        #         '209.127.138.10',
        #         5784,
        #         True,
        #         "lmkmstok",
        #         "18jn75w08b1h",
        # )

        # for p in proxies:
        #     if p.get("country_code") == "US" and p.get("valid") == True:
        #         _proxy = (
        #             'HTTP',
        #             p.get("proxy_address"),
        #             p.get("port"),
        #             True,
        #             p.get("username"),
        #             p.get("password"),
        #         )
        #         break


        # print(f"[Telegram] proxy {_proxy}")

        cls._client = TelegramClient(
            "bot",
            api_id=Config.API_ID,
            api_hash=Config.API_HASH,
            # proxy=_proxy,
        )

        await cls._client.start(bot_token=Config.BOT_TOKEN)  # type: ignore
        log.info(f"✅ Telegram Bot started...{Config.VERSION}")
        await cls._client.send_message(Config.USER_ID, f"MarketBot started...{Config.VERSION}")

    @classmethod
    async def close(cls):
        if cls._client:
            await cls._client.disconnect()  # type: ignore
            cls._client = None
            log.info("❌ Telegram Bot closed...")

    @classmethod
    async def send_message(cls, message: str):
        if not cls._client:
            return
        await cls._client.send_message(Config.USER_ID, message)

    @classmethod
    def set_message_callback(cls, callback):
        cls._message_callback = callback

    @classmethod
    async def listen_messages(cls):
        if not cls._client:
            raise RuntimeError("Telegram client not started")

        @cls._client.on(events.NewMessage(chats=Config.USER_ID))
        async def handler(event):
            if cls._message_callback:
                await cls._message_callback(event.message.message)

        await cls._client.run_until_disconnected()  # type: ignore
