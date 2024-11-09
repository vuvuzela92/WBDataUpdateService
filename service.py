import datetime
from pprint import pprint
from DATABASE.database import Database
from DATABASE.postgresql.repositories.article import ArticleTable
from DATABASE.postgresql.repositories.orders_revenues import OrdersRevenuesTable
from DATABASE.postgresql.repositories.net_profit_from_sales import NetProfitFromSalesTable
import asyncio
from APIWildberries.analytics import AnalyticsNMReport
from googlesheet import PCGoogleSheet, update_columns_in_purchase_calculation
from settings import get_wb_tokens, Setting
from utils import net_profit_calculation
from APIWildberries.statistics import StatisticWB
from DATABASE.postgresql.repositories.sales_data import SalesTable


class Service:
    async def get_nm_ids_by_account(self, account, db):
        """Возвращает список артикулов с ключом аккаунта"""
        async with db.acquire() as connection:
            article_data = ArticleTable(db=connection)
            result = await article_data.get_account_articles(account=account)
        return result

    async def get_orders_revenues_data_by_wb(self, account, token, nm_ids, begin_date, end_date):
        """Получение данных по воронке по дням"""
        analytics = AnalyticsNMReport(token=token)
        orders_revenues_data = await analytics.get_last_days_revenue(account=account, nm_ids=nm_ids,
                                                                     begin_date=begin_date, end_date=end_date)
        return orders_revenues_data

    async def update_orders_revenues_data_in_db(self, orders_revenue_data, db):
        """Актуализация данных с воронки в БД в таблице orders_revenues"""
        async with db.acquire() as connection:
            orders_revenue_table = OrdersRevenuesTable(db=connection)
            await orders_revenue_table.update_data(data=orders_revenue_data)

    async def update_orders_revenue_data(self, db, account=None, token=None, ):
        account_nm_ids = await self.get_nm_ids_by_account(account=account.upper(), db=db)
        # Получаем текущую дату и время
        current_date = datetime.datetime.now()

        # Форматируем даты в нужный формат
        end_date = current_date.strftime("%Y-%m-%d %H:%M:%S")
        begin_date = current_date.strftime("%Y-%m-%d 00:00:00")

        order_revenues_data = await self.get_orders_revenues_data_by_wb(nm_ids=account_nm_ids[account.upper()],
                                                                        begin_date=begin_date,
                                                                        end_date=end_date, token=token,
                                                                        account=account.upper())
        await self.update_orders_revenues_data_in_db(orders_revenue_data=order_revenues_data, db=db)

    async def update_orders_revenue_data_all_account(self):
        api_tokens = await get_wb_tokens()

        async with Database() as connection:
            tasks = []
            for account, token in api_tokens.items():
                task = asyncio.create_task(self.update_orders_revenue_data(account=account, token=token, db=connection))
                tasks.append(task)

            await asyncio.gather(*tasks)


class SalesService:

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

    async def get_net_profit_from_sales_data_by_db_latest_days(self, db, days=30):
        net_profit_from_sales = NetProfitFromSalesTable(db=db)
        db_result = await net_profit_from_sales.get_latest_30_days(days=days)

        from_table_result = {}
        for res in db_result:
            date_ymd = res['date'].strftime(format="%d-%m-%Y")
            date_md = res['date'].strftime("%d.%m")
            if res["article_id"] not in from_table_result:
                from_table_result[res["article_id"]] = {}
            from_table_result[res["article_id"]][date_ymd] = int(res['sum_by_sales'])
            from_table_result[res["article_id"]][date_md] = int(res['result_net_profit'])
        pprint(from_table_result)
        return from_table_result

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

    async def count_result_by_data(self, sales_data):
        count_result = {}

        for i in sales_data:
            nm_id = i['nmId']
            if nm_id not in count_result:
                count_result[nm_id] = 0
            count_result[nm_id] += 1

        return count_result

    async def add_sales_data_in_db(self, data, db):

        # async with Database() as connection:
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

    async def add_net_profit_sales_data_in_db(self, data, db):
        nps_table = NetProfitFromSalesTable(db=db)
        await nps_table.add_data(data)

    async def check_and_add_headers(self):
        pass


async def updating_sales_data_in_the_table():
    sales_service = SalesService()
    gs_service = PCGoogleSheet(
        spreadsheet=Setting().SPREADSHEET,
        sheet=Setting().SHEET,
        creds_json=Setting().CREEDS_FILE_NAME
    )
    yesterday = datetime.datetime.today() - datetime.timedelta(days=1)
    yesterday_format_from_resp = yesterday.strftime(format="%Y-%m-%d")
    yesterday_format_from_header_dmy = yesterday.strftime(format="%d-%m-%Y")
    yesterday_header_format_dm = yesterday.strftime("%d.%m")

    # if gs_service.check_last_day_header_from_table(yesterday_header_format_dm):
    #     gs_service.shift_orders_header(day=yesterday_header_format_dm)
    #     print(f"Добавлен новый заголовок: {yesterday_header_format_dm}")
    #
    # if gs_service.check_last_day_header_from_table(yesterday_format_from_header_dmy):
    #     gs_service.shift_revenue_columns_to_the_left(last_day=yesterday_format_from_header_dmy)
    #     print(f"Добавлен новый заголовок: {yesterday_format_from_header_dmy}")
    print("Актуализируем данные по артикулам из листа MAIN в лист ПРОДАЖИ")
    # перенос данных с main в продажи
    update_columns_in_purchase_calculation()
    # актуализация данных в бд с апи вб по sales
    async with Database() as connection:
        # добавляем данные за вчерашний день в бд
        await sales_service.add_all_data_in_db(db=connection, day=yesterday_format_from_resp)

        # получаем данные с таблицы по себесу налогу и проценту по условиям
        sheet_data = await gs_service.get_cost_price_by_articles()
        # #  данные по продажам за вчерашний день
        database_data = await sales_service.get_sales_data_by_db(db=connection, day=yesterday_format_from_resp)
        #
        # # сводим данные с бд получаем значение ЧП определяем по дням
        result_data = await net_profit_calculation(db_data=database_data, sheet_data=sheet_data)
        # pprint(result_data)
        # print(len(result_data))
        await sales_service.add_net_profit_sales_data_in_db(db=connection, data=result_data)

        # получаем данные с таблицы net_profit_from_sales за последние 30 дней
        result = await sales_service.get_net_profit_from_sales_data_by_db_latest_days(db=connection)
        pprint(result)
    # update rows
    gs_service.update_revenue_rows(result)


async def test2():
    sales_service = SalesService()
    gs_service = PCGoogleSheet(
        spreadsheet=Setting().SPREADSHEET,
        sheet=Setting().SHEET,
        creds_json=Setting().CREEDS_FILE_NAME
    )
    yesterday = datetime.datetime.today() - datetime.timedelta(days=13)
    yesterday_reformat = yesterday.strftime(format="%Y-%m-%d")
    yesterday_header_format = yesterday.strftime("%d.%m")
    #  актуализация по дню
    #  актуализация артикулов и сопутствующих данных

    # todo получение данных по артикулу, закуп. цене, налогу, проценту... с таблицы Продажи

    # todo получения данных по продажам с апи вб
    # todo проведение расчета на основе данных по продажам и данных с таблицы
    # todo актуализируем данные в двух таблицах в бд (sales, net_profit_from_sales)


asyncio.run(updating_sales_data_in_the_table())
