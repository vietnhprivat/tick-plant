import clickhouse_connect
import dagster as dg
from clickhouse_connect.driver.client import Client


class ClickHouseResource(dg.ConfigurableResource):
    host: str = "localhost"
    port: int = 8123
    user: str = "tickplant"
    password: str = "tickplant"
    database: str = "tickplant"

    def get_client(self) -> Client:
        return clickhouse_connect.get_client(
            host=self.host,
            port=self.port,
            username=self.user,
            password=self.password,
            database=self.database,
        )
