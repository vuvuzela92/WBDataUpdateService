import asyncio
import datetime
from importlib.metadata import pass_none
from pprint import pprint

from APIWildberries.analytics import AnalyticsNMReport
from DATABASE.database import Database
from DATABASE.postgresql.repositories.goods_returns_dev import GoodsReturnsDev
from settings import get_wb_tokens


class GoodsReturn:
    def __init__(self):
        self.analytics = AnalyticsNMReport

    async def get_goods_returns_data(self):
        date_to = datetime.datetime.today().date()
        date_from = date_to - datetime.timedelta(days=29)
        # logger.info(f"date_to : {date_to}")
        # logger.info(f"date_from : {date_from}")
        data_to_update = []

        tasks = []
        tokens = await get_wb_tokens()
        for account, token in tokens.items():
            task = asyncio.create_task(self.analytics(token=token, account=account).get_return_goods_data(date_to=str(date_to), date_from=str(date_from)))
            tasks.append(task)

        gather_result = await asyncio.gather(*tasks)
        pprint(gather_result)
        return gather_result


    async def actualize_goods_returns_in_db(self):
        data_to_update = await self.get_goods_returns_data()
        async with Database() as pool:

            conn_goods_returns_dev = GoodsReturnsDev(db=pool)
            await conn_goods_returns_dev.upsert_goods_returns_data(returns_data=data_to_update)
