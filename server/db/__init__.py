import certifi

from config import Config
from server.db.clickhouse_db import ClickHouseDB
from server.db.mongo_db import MongoDB

# Create global MongoDB instance
mongodb_client = MongoDB(
    uri=Config.DB_URI, db_name=Config.DB_NAME, tlsCAFile=certifi.where()
)


clickhouse_client = ClickHouseDB(
    host=Config.CLICK_HOUSE_HOST,
    port=8123,
    username=Config.CLICK_HOUSE_USERNAME,
    password=Config.CLICK_HOUSE_PASSWORD,
    database=Config.CLICK_HOUSE_DB,
)
