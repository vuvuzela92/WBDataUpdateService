import asyncio
import datetime

from APIWildberries.statistics import StatisticWB
from DATABASE.database import Database
from DATABASE.postgresql.repositories.sales_data import SalesTable
from googlesheet import PCGoogleSheet
from settings import get_wb_tokens, Setting
from logger import app_logger as logger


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
        results = await asyncio.gather(*tasks, return_exceptions=True)

        for account, result in zip(tokens.keys(), results):
            if isinstance(result, Exception):
                logger.error(f"Аккаунт {account}: неожиданная ошибка — {result}")

        for sales_data in results:
            if isinstance(sales_data, Exception):
                continue
            if len(sales_data) > 0:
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


async def actualize_data_in_db():
    gs_connect = PCGoogleSheet(creds_json=Setting().CREEDS_FILE_NAME, sheet=Setting().BUYOUTS_COUNT_SHEET,
                               spreadsheet=Setting().SPREADSHEET)
    # yesterday = datetime.datetime.today().date() - datetime.timedelta(days=1)
    # 30 дней назад
    sales_service = SalesService()
    yesterday = datetime.datetime.today() - datetime.timedelta(days=39)
    add_from_table_data = {}
    for i in range(10):
        day = yesterday + datetime.timedelta(days=i)
        async with Database() as connection:
            yesterday_format_from_resp = day.strftime(format="%Y-%m-%d")
            logger.info(f"yesterday_format_from_resp : {yesterday_format_from_resp}")
            result_db = await sales_service.get_sales_data_by_db(db=connection, day=yesterday_format_from_resp)

            for article, data in result_db.items():
                format_date = data['date'].strftime("%d.%m")
                if int(article) not in add_from_table_data:
                    add_from_table_data[int(article)] = {}
                add_from_table_data[int(article)][format_date] = data['sales_count']

    # pprint(add_from_table_data)
    await gs_connect.add_data_to_count_list(dict_data=add_from_table_data)
