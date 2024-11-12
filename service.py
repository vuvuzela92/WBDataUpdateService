import datetime
from pprint import pprint
from DATABASE.database import Database
from DATABASE.postgresql.repositories.accurate_npd_purchase_calculation import AccurateNetProfitPCTable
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

        yesterday = current_date - datetime.timedelta(days=1)
        start_of_yesterday = datetime.datetime(yesterday.year, yesterday.month, yesterday.day)
        end_of_yesterday = start_of_yesterday + datetime.timedelta(days=1) - datetime.timedelta(seconds=1)
        # Форматируем даты в нужный формат
        yesterday_end_date = end_of_yesterday.strftime("%Y-%m-%d %H:%M:%S")
        yesterday_begin_date = start_of_yesterday.strftime("%Y-%m-%d %H:%M:%S")

        order_revenues_data = await self.get_orders_revenues_data_by_wb(nm_ids=account_nm_ids[account.upper()],
                                                                        begin_date=yesterday_begin_date,
                                                                        end_date=yesterday_end_date, token=token,
                                                                        account=account.upper())
        await self.update_orders_revenues_data_in_db(orders_revenue_data=order_revenues_data, db=db)

        return order_revenues_data

    async def update_orders_revenue_data_all_account(self):
        orders_service = OrdersRevenuesService()
        api_tokens = await get_wb_tokens()
        gs_main = PCGoogleSheet(creds_json=Setting().CREEDS_FILE_NAME, sheet=Setting().UNIT_SHEET,
                                spreadsheet=Setting().UNIT_SPREADSHEET)
        calculations_from_orders = PCGoogleSheet(creds_json=Setting().CREEDS_FILE_NAME, sheet=Setting().ORDERS_SHEET,
                                                 spreadsheet=Setting().SPREADSHEET)
        # получение чп с листа MAIN и расчет от заказов
        net_profit_main = gs_main.create_lk_articles_dict(np_columns_name="Чистая прибыль 1ед.")
        net_profit_calc_from_orders = calculations_from_orders.create_lk_articles_dict()
        current_time = datetime.datetime.now().time()  # время для ЧП

        # net_profit_main_values = {}
        net_profit_calc_from_orders_values = {}
        for account, values in net_profit_calc_from_orders.items():
            # net_profit_main_values.update(values)
            net_profit_calc_from_orders_values.update(values)

        async with Database() as connection:
            tasks = []
            for account, token in api_tokens.items():
                task = asyncio.create_task(self.update_orders_revenue_data(account=account, token=token, db=connection))
                tasks.append(task)

            results = await asyncio.gather(*tasks)

            psql_data_update = {}
            for res_data in results:
                for article, article_data in res_data.items():
                    # print(article_data)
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
            # todo актуализация данных в БД accurate_net_profit_data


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


class OrdersRevenuesService:
    async def add_data_in_db_psql_purchase_calculation(self, psql_data_update, net_profit_time, nm_ids_table_data, db):
        try:
            accurate_net_profit_pc_table = AccurateNetProfitPCTable(db=db)
            print("Смотрим данные в psql_data_update")
            for date, psql_data in psql_data_update.items():
                nm_ids_list = list(psql_data.keys())
                print("Запрос по новым артикулам")
                psql_new_nm_ids = await accurate_net_profit_pc_table.check_nm_ids(nm_ids=nm_ids_list, account=None,
                                                                                  date=date)
                print("новые артикулы которых нет в таблице accurate_npd_purchase_calculation:", psql_new_nm_ids, date)
                "Добавляем данные в бд psql"
                if psql_new_nm_ids:  # добавляем новые артикулы в бд psql
                    # если новых артикулов нет в таблице net_profit, то будут добавлены
                    await accurate_net_profit_pc_table.add_new_article_net_profit_data(time=net_profit_time,
                                                                                       data=psql_data,
                                                                                       nm_ids_net_profit=nm_ids_table_data,
                                                                                       new_nm_ids=psql_new_nm_ids)
                    print("артикулы в бд таблицы accurate_npd_purchase_calculation актуализированы")

                # актуализируем информацию по полученному с таблицы чп по артикулам
                await accurate_net_profit_pc_table.update_net_profit_data(time=net_profit_time,
                                                                          response_data=psql_data,
                                                                          nm_ids_table_data=nm_ids_table_data,
                                                                          date=date)
            print("актуализированы данные в бд таблицы accurate_npd_purchase_calculation")
        except KeyError as e:
            print("[ERROR] (func) add_data_in_db_psql_purchase_calculation, KeyError", e)

    async def update_purchase_calculation_data(self):
        gs_pc_service = PCGoogleSheet(creds_json=Setting().CREEDS_FILE_NAME, sheet=Setting().ORDERS_SHEET,
                                      spreadsheet=Setting().SPREADSHEET)

        date_object = datetime.datetime.today() - datetime.timedelta(days=1)
        yesterday = date_object.strftime("%d-%m-%Y")
        print(yesterday)
        if gs_pc_service.check_last_day_header_from_table(yesterday):
            gs_pc_service.shift_revenue_by_orders_headers(day=yesterday)
            print(f"Добавлен новый заголовок: {yesterday}")
        print("Актуализируем данные по артикулам из листа MAIN в лист Расчет от заказов")
        update_columns_in_purchase_calculation()
        print(" актуализируем данные по продажам из бд в лист Расчет от заказов")
        async with Database() as connection:
            purchase_calculation_table = AccurateNetProfitPCTable(db=connection)
            database_result = await purchase_calculation_table.get_net_profit_by_latest_dates()
            edit_result = {}
            for res in database_result:
                article_id = res['article_id']
                snp = int(res['snp'])
                date = str(res['date'])
                if article_id not in edit_result:
                    edit_result[article_id] = {}
                edit_result[article_id][date] = snp

            print(edit_result)
        gs_pc_service.update_revenue_rows(edit_result)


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

    if gs_service.check_last_day_header_from_table(yesterday_header_format_dm):
        gs_service.shift_orders_header(day=yesterday_header_format_dm)
        print(f"Добавлен новый заголовок: {yesterday_header_format_dm}")

    if gs_service.check_last_day_header_from_table(yesterday_format_from_header_dmy):
        gs_service.shift_revenue_columns_to_the_left(last_day=yesterday_format_from_header_dmy)
        print(f"Добавлен новый заголовок: {yesterday_format_from_header_dmy}")
    print("Актуализируем данные по артикулам из листа MAIN в лист ПРОДАЖИ")
    # перенос данных с main в продажи
    update_columns_in_purchase_calculation()
    # актуализация данных в бд с апи вб по sales
    async with Database() as connection:
        # добавляем данные за вчерашний день в бд
        await sales_service.add_all_data_in_db(db=connection, day=yesterday_format_from_resp)

        # получаем данные с таблицы по себесу налогу и проценту по условиям
        sheet_data = await gs_service.get_cost_price_by_articles()
        # данные по продажам за вчерашний день
        database_data = await sales_service.get_sales_data_by_db(db=connection, day=yesterday_format_from_resp)
        #
        # сводим данные с бд получаем значение ЧП определяем по дням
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
    orders = Service()
    await orders.update_orders_revenue_data_all_account()
    orders_revenues = OrdersRevenuesService()
    await orders_revenues.update_purchase_calculation_data()

# asyncio.run(test2())
