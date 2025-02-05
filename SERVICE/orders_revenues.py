import asyncio
import datetime

from APIWildberries.analytics import AnalyticsNMReport
from DATABASE.database import Database
from DATABASE.postgresql.repositories.orders_revenues import OrdersRevenuesTable
from SERVICE.accurate_npd_purchase_calculation import AccurateNetProfitPurchaseCalculationService
from SERVICE.article import ArticleService
from googlesheet import PCGoogleSheet
from settings import get_wb_tokens, Setting


class OrdersRevenuesService:

    async def get_all_account_orders_revenues_data_by_day(self, days_ago):
        api_tokens = await get_wb_tokens()
        article_service = ArticleService()
        nm_ids_by_account = await article_service.get_articles_by_account()
        # Получаем текущую дату и время
        current_date = datetime.datetime.now()
        yesterday = current_date - datetime.timedelta(days=days_ago)
        start_of_yesterday = datetime.datetime(yesterday.year, yesterday.month, yesterday.day)
        end_of_yesterday = start_of_yesterday + datetime.timedelta(days=1) - datetime.timedelta(seconds=1)
        # Форматируем даты в нужный формат
        yesterday_end_date = end_of_yesterday.strftime("%Y-%m-%d %H:%M:%S")
        yesterday_begin_date = start_of_yesterday.strftime("%Y-%m-%d %H:%M:%S")
        print(yesterday_begin_date)
        print(yesterday_end_date)
        print(start_of_yesterday.date())
        tasks = []
        orders_revenues = OrdersRevenuesService()
        for account, token in api_tokens.items():
            print(account.capitalize())
            nm_ids = nm_ids_by_account[account.upper()]
            task = asyncio.create_task(
                orders_revenues.get_orders_revenues_data_by_wb(nm_ids=nm_ids, account=account, token=token, begin_date=yesterday_begin_date,
                                                               end_date=yesterday_end_date))
            tasks.append(task)
        together_result = await asyncio.gather(*tasks)

        ready_orders_revenues_data = {}

        for res in together_result:
            ready_orders_revenues_data.update(res)

        return ready_orders_revenues_data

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

    async def update_orders_revenue_data(self, db, account=None, token=None, yesterday_end_date=None, yesterday_begin_date=None):
        article = ArticleService()
        account_nm_ids = await article.get_nm_ids_by_account(account=account.upper(), db=db)

        order_revenues_data = await self.get_orders_revenues_data_by_wb(nm_ids=account_nm_ids[account.upper()],
                                                                        begin_date=yesterday_begin_date,
                                                                        end_date=yesterday_end_date, token=token,
                                                                        account=account.upper())
        await self.update_orders_revenues_data_in_db(orders_revenue_data=order_revenues_data, db=db)

        return order_revenues_data

    async def update_orders_revenue_data_all_account(self):
        orders_service = AccurateNetProfitPurchaseCalculationService()
        api_tokens = await get_wb_tokens()
        calculations_from_orders = PCGoogleSheet(creds_json=Setting().CREEDS_FILE_NAME, sheet=Setting().ORDERS_SHEET,
                                                 spreadsheet=Setting().SPREADSHEET)
        # получение чп с листа MAIN и расчет от заказов
        net_profit_calc_from_orders = calculations_from_orders.create_lk_articles_dict()
        current_time = datetime.datetime.now().time()  # время для ЧП

        # net_profit_main_values = {}
        net_profit_calc_from_orders_values = {}
        for account, values in net_profit_calc_from_orders.items():
            # net_profit_main_values.update(values)
            net_profit_calc_from_orders_values.update(values)

        # Получаем текущую дату и время
        current_date = datetime.datetime.now()
        yesterday = current_date - datetime.timedelta(days=1)
        start_of_yesterday = datetime.datetime(yesterday.year, yesterday.month, yesterday.day)
        end_of_yesterday = start_of_yesterday + datetime.timedelta(days=1) - datetime.timedelta(seconds=1)
        # Форматируем даты в нужный формат
        yesterday_end_date = end_of_yesterday.strftime("%Y-%m-%d %H:%M:%S")
        yesterday_begin_date = start_of_yesterday.strftime("%Y-%m-%d %H:%M:%S")

        async with Database() as connection:
            tasks = []
            for account, token in api_tokens.items():
                task = asyncio.create_task(self.update_orders_revenue_data(account=account, token=token, db=connection,
                                                                           yesterday_end_date=yesterday_end_date,
                                                                           yesterday_begin_date=yesterday_begin_date))
                tasks.append(task)

            results = await asyncio.gather(*tasks)

            psql_data_update = {}
            for res_data in results:
                for article, article_data in res_data.items():
                    if article_data["date"] not in psql_data_update:
                        psql_data_update[article_data["date"]] = {}
                    psql_data_update[article_data["date"]][article] = article_data

            # актуализация данных в БД accurate_npd_purchase_calculation (net_profit_main_values)
            await orders_service.add_data_in_db_psql_purchase_calculation(
                nm_ids_table_data=net_profit_calc_from_orders_values,
                net_profit_time=current_time,
                psql_data_update=psql_data_update,
                db=connection
            )



    # async def actualize_orders_revenues_db(self):
    #     api_tokens = await get_wb_tokens()
    #     gs_connect = ...
    #     analytics = AnalyticsNMReport()
    #
    #     async with Database() as connection:
    #         tasks = []
    #         for account, token in api_tokens.items():
    #             task = asyncio.create_task(self.update_orders_revenue_data(account=account, token=token, db=connection,
    #                                                                        yesterday_end_date=yesterday_end_date,
    #                                                                        yesterday_begin_date=yesterday_begin_date))
    #             tasks.append(task)
    #
    #         results = await asyncio.gather(*tasks)
