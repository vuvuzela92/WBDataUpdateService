import asyncio

from APIWildberries.statistics import StatisticWB
from DATABASE.postgresql.repositories.sales_data import SalesTable
from settings import get_wb_tokens


class SalesService:
    async def get_sales_data_by_db_latest_days(self, db, days=30):
        sales_table = SalesTable(db=db)
        results = await sales_table.get_latest_30_days(days=days)
        latest_days_result = []
        #
        for res in results:
            latest_days_result.append(
                {
                    "article_id": res['article_id'],
                    "date": res['date'],
                    "pwd": round(res['pwd']),
                    "count_sales": res['count_sales']
                }
            )

        return latest_days_result

    async def get_sales_data_wb(self, account, token, day):

        response_sales_data = StatisticWB(token=token, account=account)
        result = await response_sales_data.get_sales_data(day)
        return result

    async def add_sales_data_in_db(self, data, db):

        sales = SalesTable(db=db)
        await sales.add_data(data=data)

    async def add_all_data_in_db(self, db, day):
        'Добавляем данные за вчерашний день в БД'
        tokens = await get_wb_tokens()
        tasks = []
        for account, token in tokens.items():
            task = asyncio.create_task(self.get_sales_data_wb(account=account, token=token, day=day))
            tasks.append(task)
        results = await asyncio.gather(*tasks)

        for sales_data in results:
            await self.add_sales_data_in_db(sales_data, db=db)

    async def get_sales_data_by_db(self, db, day):
        sales_table = SalesTable(db=db)
        result = await sales_table.get_group_data(day=day)

        edit_result = {}

        for data in result:
            edit_result[data['article_id']] = {
                "article_id": data['article_id'],
                "sum_pwd": int(data['sum_pwd']),
                "sales_count": data['count_sales'],
                "date": data['date']
            }
        return edit_result
