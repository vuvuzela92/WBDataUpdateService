import datetime
from pprint import pprint
import asyncio

from DATABASE.postgresql.repositories.assembly_task import AssemblyTaskTable
from DATABASE.postgresql.repositories.status_assembly_task import StatusAssemblyTaskTable
from settings import get_wb_tokens, Setting
from utils import net_profit_calculation, merge_dicts, calculate_sum_for_logistic, convert_to_moscow_date, elapsed_number_of_hours, what_stage

from googlesheet import PCGoogleSheet, update_columns_in_purchase_calculation

from APIWildberries.content import ListOfCardsContent
from APIWildberries.marketplace import LeftoversMarketplace, WarehouseMarketplaceWB, AssemblyTasksMarketplaceWB
from APIWildberries.prices_and_discounts import ListOfGoodsPricesAndDiscounts
from APIWildberries.tariffs import CommissionTariffs
from APIWildberries.statistics import StatisticWB
from APIWildberries.analytics import AnalyticsNMReport, AnalyticsWarehouseLimits

from DATABASE.database import Database
from DATABASE.postgresql.repositories.accurate_npd_purchase_calculation import AccurateNetProfitPCTable
from DATABASE.postgresql.repositories.article import ArticleTable
from DATABASE.postgresql.repositories.orders_revenues import OrdersRevenuesTable
from DATABASE.postgresql.repositories.net_profit_from_sales import NetProfitFromSalesTable
from DATABASE.postgresql.repositories.sales_data import SalesTable
from DATABASE.postgresql.repositories.cost_price import CostPriceTable


class Service:
    async def get_full_quantity_from_mp_warehouse(self,article_data):
        tokens = await get_wb_tokens()
        accounts_barcodes = {}
        articles_data = await get_card_data()

        for article, data in articles_data.items():
            account = data['account']
            barcode = data['barcode']
            if account not in accounts_barcodes:
                accounts_barcodes[account] = []
                accounts_barcodes[account].append(barcode)

        tasks = []
        for account, token in tokens.items():
            task = asyncio.create_task(
                get_quantity_from_mp_warehouse(account=account, barcodes=accounts_barcodes[account], token=token))
            tasks.append(task)
        results = await asyncio.gather(*tasks)
        for res in results:
            print(res)

    async def get_data_by_return_goods(self):
        api_tokens = await get_wb_tokens()
        date_to = datetime.datetime.today().date()
        date_from = date_to - datetime.timedelta(days=31)
        print(date_to)
        print(date_from)
        tasks = []
        for account, token in api_tokens.items():
            print(account)
            analytics = AnalyticsNMReport(token=token)
            task = asyncio.create_task(analytics.get_return_goods_data(date_from=str(date_from), date_to=str(date_to)))
            tasks.append(task)

        together_result = await asyncio.gather(*tasks)
        all_statuses = set()
        all_count_data = []
        for results in together_result:
            # pprint(results)
            print("Количество данны:", len(results))
            for res in results['report']:
                # pprint(res)
                all_statuses.add(res['status'])
                if res['status'] not in ("Выдано", "В пути в пвз"):
                    all_count_data.append(res)
        pprint(all_count_data)
        print(all_statuses)
        print(len(all_count_data))

    async def get_and_add_sopost_data(self):
        """Актуализация данных по закупочной стоимости товаров из таблицы Сопост в БД"""
        gs_connect = PCGoogleSheet(creds_json=Setting().CREEDS_FILE_NAME, sheet=Setting().SOPOST_SHEET,
                                   spreadsheet=Setting().UNIT_SPREADSHEET)

        result = await gs_connect.get_purchase_cost_from_sopost()
        async with Database() as connection:
            cost_price_table = CostPriceTable(db=connection)
            await cost_price_table.insert_new_data(result)

    async def get_actually_data_by_account(self, account, token, articles):
        """Получение данных по кабинету:
              article_id, account, length, width, height, barcode, local_vendor_code, vendor_code,
              skus, photo, logistic_from_wb_wh_to_opp, commission_wb, price, discount, subject_name,
        """
        wb_api_content = ListOfCardsContent(token=token)
        wb_api_price_and_discount = ListOfGoodsPricesAndDiscounts(token=token)
        commission_traffics = CommissionTariffs(token=token)

        print("Просмотр")
        task1 = wb_api_content.get_list_of_cards_async(nm_ids_list=articles, limit=100, account=account)
        task2 = wb_api_price_and_discount.get_log_for_nm_ids_async(filter_nm_ids=articles)
        task3 = commission_traffics.get_tariffs_box_from_marketplace_async()

        card_from_nm_ids_filter, goods_nm_ids, current_tariffs_data = await asyncio.gather(task1, task2, task3)

        merge_json_data = await merge_dicts(goods_nm_ids, card_from_nm_ids_filter)

        subject_names = set()  # итог всех полученных с карточек предметов
        for article, data in merge_json_data.items():
            if "local_vendor_code" in data and data["local_vendor_code"] != "не найдено":
                subject_names.add(data["subject_name"])  # собираем множество с предметами
                result_log_value = calculate_sum_for_logistic(
                    # на лету считаем "Логистика от склада WB до ПВЗ"
                    for_one_liter=int(current_tariffs_data["boxDeliveryBase"]),
                    next_liters=int(current_tariffs_data["boxDeliveryLiter"]),
                    height=int(data['height']),
                    length=int(data['length']),
                    width=int(data['width']), )
                # добавляем результат вычислений в итоговые данные
                data["logistic_from_wb_wh_to_opp"] = result_log_value

            else:
                print(article, data)
        # получение комиссии WB
        subject_commissions = await commission_traffics.get_commission_on_subject_async(subject_names=subject_names)
        for card in merge_json_data.values():
            if subject_commissions is not None:
                for sc in subject_commissions.items():
                    if "subject_name" in card and sc[0] == card["subject_name"]:
                        card["commission_wb"] = sc[1]

        return merge_json_data

    # todo перенести в SERVICE.article
    async def get_nm_ids_by_account(self, account, db):
        """Возвращает список артикулов с ключом аккаунта"""
        async with db.acquire() as connection:
            article_data = ArticleTable(db=connection)
            result = await article_data.get_account_articles(account=account)
        return result

    # todo перенести в SERVICE.orders_revenues
    async def get_orders_revenues_data_by_wb(self, account, token, nm_ids, begin_date, end_date):
        """Получение данных по воронке по дням"""
        analytics = AnalyticsNMReport(token=token)
        orders_revenues_data = await analytics.get_last_days_revenue(account=account, nm_ids=nm_ids,
                                                                     begin_date=begin_date, end_date=end_date)
        return orders_revenues_data

    # todo перенести в SERVICE.orders_revenues
    async def update_orders_revenues_data_in_db(self, orders_revenue_data, db):
        """Актуализация данных с воронки в БД в таблице orders_revenues"""
        async with db.acquire() as connection:
            orders_revenue_table = OrdersRevenuesTable(db=connection)
            await orders_revenue_table.update_data(data=orders_revenue_data)

    # todo перенести в SERVICE.orders_revenues
    async def update_orders_revenue_data(self, db, account=None, token=None, yesterday_end_date=None, yesterday_begin_date=None):
        account_nm_ids = await self.get_nm_ids_by_account(account=account.upper(), db=db)

        order_revenues_data = await self.get_orders_revenues_data_by_wb(nm_ids=account_nm_ids[account.upper()],
                                                                        begin_date=yesterday_begin_date,
                                                                        end_date=yesterday_end_date, token=token,
                                                                        account=account.upper())
        await self.update_orders_revenues_data_in_db(orders_revenue_data=order_revenues_data, db=db)

        return order_revenues_data

    # todo перенести в SERVICE.orders_revenues
    async def update_orders_revenue_data_all_account(self):
        orders_service = OrdersRevenuesService()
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
            # todo актуализация данных в БД accurate_net_profit_data


class SalesService:

    # todo перенести в SERVICE.sales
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

    # todo перенести в SERVICE.net_profit_from_sales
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
        return from_table_result

    # todo перенести в SERVICE.sales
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

    # todo перенести в SERVICE.sales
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

    # todo перенести в SERVICE.sales
    async def add_sales_data_in_db(self, data, db):

        sales = SalesTable(db=db)
        await sales.add_data(data=data)

    # todo перенести в SERVICE.sales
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

    # todo перенести в SERVICE.net_profit_from_sales
    async def add_net_profit_sales_data_in_db(self, data, db):
        nps_table = NetProfitFromSalesTable(db=db)
        await nps_table.add_data(data)


class OrdersRevenuesService:

    # todo перенести в SERVICE.orders_revenues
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

    # todo перенести в SERVICE.accurate_net_profit_purchase_calculation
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

    # todo перенести в SERVICE.accurate_net_profit_purchase_calculation
    async def update_purchase_calculation_data(self):
        gs_pc_service = PCGoogleSheet(creds_json=Setting().CREEDS_FILE_NAME, sheet=Setting().ORDERS_SHEET,
                                      spreadsheet=Setting().SPREADSHEET)

        date_object = datetime.datetime.today() - datetime.timedelta(days=1)
        yesterday = date_object.strftime("%d-%m-%Y")
        print(yesterday)
        if gs_pc_service.check_last_day_header_from_table(yesterday):
            gs_pc_service.shift_revenue_by_orders_headers(day=yesterday)
            print(f"Добавлен новый заголовок: {yesterday}")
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

        gs_pc_service.update_revenue_rows(edit_result)
        print("данные добавлены в таблицу")

    # todo перенести в service


async def get_card_data():
    """Получение данных с карточки (account,article_id,barcode,sku,dimensions) из артикулов с таблицы"""
    from googlesheet import PCGoogleSheet
    from settings import Setting
    tokens = await get_wb_tokens()
    tasks = []
    account_articles = PCGoogleSheet(
        spreadsheet=Setting().UNIT_SPREADSHEET,
        sheet=Setting().UNIT_SHEET,
        creds_json=Setting().CREEDS_FILE_NAME
    ).create_lk_articles_list()
    for account, token in tokens.items():
        nm_ids = account_articles[account.upper()]
        list_of_cards = ListOfCardsContent(token=token)
        task = asyncio.create_task(list_of_cards.get_list_of_cards_async(nm_ids_list=nm_ids, account=account))
        tasks.append(task)

    gather_results = await asyncio.gather(*tasks)
    result = {}
    for res in gather_results:
        result.update(res)

    return result


async def get_price_and_discount_data():
    """Получение данных цены и скидки артикулов по всем кабинетам """
    from googlesheet import PCGoogleSheet
    from settings import Setting
    tokens = await get_wb_tokens()
    account_articles = PCGoogleSheet(
        spreadsheet=Setting().UNIT_SPREADSHEET,
        sheet=Setting().UNIT_SHEET,
        creds_json=Setting().CREEDS_FILE_NAME
    ).create_lk_articles_list()
    tasks = []
    for account, token in tokens.items():
        nm_ids = account_articles[account.upper()]
        price_disc = ListOfGoodsPricesAndDiscounts(token=token)
        task = asyncio.create_task(price_disc.get_log_for_nm_ids_async(filter_nm_ids=nm_ids, account=account))
        tasks.append(task)

    together_results = await asyncio.gather(*tasks)

    result = {}
    for res in together_results:
        result.update(res)


# todo перенести в service
async def get_quantity_from_wb_warehouse(articles_data):
    """Получение остатков со складов WB разделенный по складам из данных функции get_card_data"""
    tokens = await get_wb_tokens()
    accounts_barcodes = {}
    articles_data = await get_card_data()

    for article, data in articles_data.items():
        account = data['account']
        barcode = data['barcode']
        if account not in accounts_barcodes:
            accounts_barcodes[account] = {}
        accounts_barcodes[account][barcode] = {"article_id": article}

    for account, token in tokens.items():

        wh_analytics = AnalyticsWarehouseLimits(token=token)
        task_id = wh_analytics.create_report()
        wb_warehouse_qty = await wh_analytics.check_data_by_task_id(task_id=task_id)
        if task_id is not None and len(wb_warehouse_qty) > 0:
            if wb_warehouse_qty:
                for wh_data in wb_warehouse_qty:
                    if wh_data["barcode"] in accounts_barcodes[account]:
                        accounts_barcodes[account][wh_data["barcode"]].update(
                            {"warehouses": wh_data["warehouses"], "full_qty": wh_data["quantityWarehousesFull"]})

    return accounts_barcodes


# todo перенести в service
async def get_quantity_from_mp_warehouse(account, token, barcodes):
    leftovers_mp = LeftoversMarketplace(token=token)
    warehouse_wb = WarehouseMarketplaceWB(token=token)

    account_warehouses = await warehouse_wb.get_account_warehouse_async()
    barcodes_quantity_result = []
    for warehouse_id in account_warehouses:
        bqs_result = await leftovers_mp.get_amount_from_warehouses_async(
            warehouse_id=warehouse_id['id'],
            barcodes=barcodes)
        barcodes_quantity_result.extend(bqs_result)

    return {account: barcodes_quantity_result}


async def test():
    """Выгрузка с АПИ данные карточек по всем кабинетам"""
    account_articles = PCGoogleSheet(
        spreadsheet=Setting().UNIT_SPREADSHEET,
        sheet=Setting().UNIT_SHEET,
        creds_json=Setting().CREEDS_FILE_NAME
    ).create_lk_articles_list()
    tasks = []
    for account, nm_ids in account_articles.items():
        tokens = await get_wb_tokens()
        token = tokens[account.capitalize()]
        service = Service()
        task = asyncio.create_task(service.get_actually_data_by_account(
            token=token,
            account=account,
            articles=nm_ids
        ))
        tasks.append(task)

    together_results = await asyncio.gather(*tasks)
    add_in_db_result = {}

    for res in together_results:
        add_in_db_result.update(res)


async def test2():
    gs_connect = PCGoogleSheet(
        spreadsheet=Setting().SPREADSHEET,
        sheet=Setting().SHEET,
        creds_json=Setting().CREEDS_FILE_NAME
    )
    print("попытка очистки строк")
    await gs_connect.clean_rows_save_formulas()
    print("очистка завершена")


# todo перенести в service
async def add_buyouts_count():
    yesterday = datetime.datetime.today().date() - datetime.timedelta(days=1)
    # 30 дней назад
    thirty_days_ag = yesterday - datetime.timedelta(days=45)
    print(yesterday)
    print(thirty_days_ag)
    # print(yesterday)
    gs_connect = PCGoogleSheet(creds_json=Setting().CREEDS_FILE_NAME, sheet=Setting().BUYOUTS_COUNT_SHEET,
                               spreadsheet=Setting().SPREADSHEET)

    result = {}
    # # todo получение данных с БД по article, wild, дата последнего дня
    async with Database() as connection:
        net_profit_from_sales = NetProfitFromSalesTable(db=connection)
        test_result_db = await net_profit_from_sales.get_buyouts_count_by_interval_days(day_start=thirty_days_ag,
                                                                                        day_end=yesterday)

        # pprint(test_result_db)
        print(len(test_result_db))
        for record in test_result_db:
            nm_id = record['nm_id']
            local_vendor_code = record['local_vendor_code']
            count_by_sales = record['count_by_sales']
            date = record['date']
            formatted_date = date.strftime("%d.%m")

            if nm_id not in result:
                result[nm_id] = {
                    "wild": local_vendor_code,
                    formatted_date: count_by_sales  # Ключ - дата в формате "дд.мм", значение - count_by_sales
                }
            result[nm_id][formatted_date] = count_by_sales

    pprint(result)
    print(len(result))
    #     buyouts_count_result = await net_profit_from_sales.get_buyouts_count_by_day(yesterday)
    #     for record in buyouts_count_result:
    #         nm_id = record['nm_id']
    #         local_vendor_code = record['local_vendor_code']
    #         count_by_sales = record['count_by_sales']
    #         date = record['date']
    #         formatted_date = date.strftime("%d.%m")
    #
    #         result[nm_id] = {
    #             "wild": local_vendor_code,
    #             formatted_date: count_by_sales  # Ключ - дата в формате "дд.мм", значение - count_by_sales
    #         }
    # pprint(len(result))
    #
    # # todo актуализация данных в таблице по вчерашнему дню - update rows
    # если нет текущего дня
    # if gs_connect.check_header(header=yesterday):
    #     print(f"Нет текущего дня {yesterday} в листах. Сервис сместит данные по дням")

    await gs_connect.add_data_to_count_list(dict_data=result)
    print("Данные по выкупам обновлены в таблице")
    # #
    # # # todo проверка вчерашней даты в таблице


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
            print(yesterday_format_from_resp)
            result_db = await sales_service.get_sales_data_by_db(db=connection, day=yesterday_format_from_resp)

            for article, data in result_db.items():
                format_date = data['date'].strftime("%d.%m")
                if int(article) not in add_from_table_data:
                    add_from_table_data[int(article)] = {}
                add_from_table_data[int(article)][format_date] = data['sales_count']

    # pprint(add_from_table_data)
    await gs_connect.add_data_to_count_list(dict_data=add_from_table_data)


class AssemblyTaskService:
    # todo перенести все в SERVICE.assembly_task
    async def actualize_assembly_tasks_from_db(self):
        """Актуализация сборочных заданий с WB API в бд assembly_task """
        tokens = await get_wb_tokens()
        date_from = str(datetime.datetime.today().date() - datetime.timedelta(days=1))
        tasks = []
        #  получаем данные по сбор задания с вб апи
        for account, token in tokens.items():
            assembly_task_wb = AssemblyTasksMarketplaceWB(account=account, token=token)
            task = asyncio.create_task(assembly_task_wb.get_actually_info_by_assembly_tasks(date_from=date_from))  # получение сборочных заданий c wb
            tasks.append(task)

        together_result = await asyncio.gather(*tasks)
        print("получили данные")
        ass_task_data = []
        for assembly_tasks_response in together_result:
            for account, as_tasks in assembly_tasks_response.items():
                for as_task in as_tasks:
                    ass_task_data.append(
                        (as_task['id'],
                         as_task['nmId'],
                         as_task['article'],
                         convert_to_moscow_date(as_task['createdAt']),
                         convert_to_moscow_date(as_task['createdAt']),
                         as_task['supplyId'],
                         as_task['orderUid'],
                         as_task['rid'])
                    )

        async with Database() as connection:
            assembly_task_db = AssemblyTaskTable(db=connection)
            await assembly_task_db.add_data(ass_task_data)

    async def actualize_status_assembly_tasks_db(self):
        """Актуализация статусов по сборочным заданиям в БД"""
        async with Database() as connection:
            assembly_task_db = AssemblyTaskTable(db=connection)
            assembly_tasks_db_result = await assembly_task_db.get_data()

        assembly_tasks_by_account = {}
        for atc in assembly_tasks_db_result:
            account = atc['account']
            task_id = atc['task_id']
            if account not in assembly_tasks_by_account:
                assembly_tasks_by_account[account] = []
            assembly_tasks_by_account[account].append(task_id)
        tasks_status = []
        for account, task_ids in assembly_tasks_by_account.items():
            tokens = await get_wb_tokens()
            assembly_task_wb = AssemblyTasksMarketplaceWB(account=account, token=tokens[account.capitalize()])
            task_status = asyncio.create_task(assembly_task_wb.get_status_assembly_task(task_ids))
            tasks_status.append(task_status)
        #
        gather_tasks_status_result = await asyncio.gather(*tasks_status)
        records_for_update = []
        update_datetime = datetime.datetime.today()
        for results in gather_tasks_status_result:
            for res in results:
                records_for_update.append(
                    (res['id'], res['supplierStatus'], res['wbStatus'], update_datetime)
                )

        async with Database() as connection:
            status_assembly_task = StatusAssemblyTaskTable(db=connection)
            await status_assembly_task.update_data(data=records_for_update)

    async def add_assembly_tasks_by_wild_from_table(self):
        print("[INFO] Актуализация сборочных заданий с WB API в бд assembly_task")
        await self.actualize_assembly_tasks_from_db()
        print("[INFO] Актуализация статусов по сборочным заданиям в БД")
        print("[INFO] Сбор данных по всем сборочным заданиям и их отменам")
        current_time = str(datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
        await self.actualize_status_assembly_tasks_db()
        async with Database() as connection:
            status_assembly_task = StatusAssemblyTaskTable(db=connection)
            wild_count_cancel_data = await status_assembly_task.get_count_status_data_by_wild()
            check_metawilds_data = await self.check_metawild()
            metawilds_data, betawilds_list = check_metawilds_data['metawilds_data'], check_metawilds_data['betawild_list']

            data_to_update_from_table = {}
            metawilds_data_to_update_from_table = {}
            list_metawilds_data_to_update_from_table = []
            for db_data in wild_count_cancel_data:
                local_vendor_code = db_data['local_vendor_code']
                cancels = db_data['canceled_count']
                all_task_count = db_data['total_rows']

                if local_vendor_code not in data_to_update_from_table:
                    data_to_update_from_table[local_vendor_code] = {"Заказы": 0, "Отмены": 0}
                data_to_update_from_table[local_vendor_code]['Заказы'] += all_task_count
                data_to_update_from_table[local_vendor_code]['Отмены'] += cancels

                if local_vendor_code in betawilds_list:
                    for m_wild, b_wild_data in metawilds_data.items():
                        if local_vendor_code in b_wild_data:
                            to_multiply = b_wild_data[local_vendor_code]
                            if m_wild not in metawilds_data_to_update_from_table:
                                metawilds_data_to_update_from_table[m_wild] = {"Заказы-наборы": 0, "Отмены-наборы": 0}
                            metawilds_data_to_update_from_table[m_wild]["Заказы-наборы"] += all_task_count * to_multiply
                            metawilds_data_to_update_from_table[m_wild]['Отмены-наборы'] += cancels * to_multiply

            for metawild, m_data in metawilds_data_to_update_from_table.items():
                if metawild in data_to_update_from_table:
                    orders = data_to_update_from_table[metawild]['Заказы']
                    cancels = data_to_update_from_table[metawild]['Отмены']
                    metawilds_data_to_update_from_table[metawild]["Заказы-наборы"] += orders
                    metawilds_data_to_update_from_table[metawild]["Отмены-наборы"] += cancels

            for metawild, m_data in metawilds_data_to_update_from_table.items():
                list_metawilds_data_to_update_from_table.append(
                    {"Наборы": metawild, "Заказы-наборы": m_data["Заказы-наборы"], "Отмены-наборы": m_data["Отмены-наборы"]}
                )

            print("[INFO] Актуализация данных в таблице Сводка(auto)")
            try:
                gs_connect = PCGoogleSheet(creds_json=Setting().CREEDS_FILE_NAME, sheet=Setting().PC_NEW_SHEET,
                                           spreadsheet=Setting().PC_NEW_SPREADSHEET)
                await gs_connect.add_data_to_count_list(dict_data=data_to_update_from_table, index_row='wild')
                await gs_connect.test_update(data_to_update=list_metawilds_data_to_update_from_table, header_id="Наборы")
                await gs_connect.add_current_time(current_time=current_time)
                print(f"Данные в таблице {Setting().PC_NEW_SPREADSHEET}, лист Сводка(auto) обновлены")
            except Exception as e:
                print(e, f"[ERROR] Ошибка актуализации данных по сводке в таблице {Setting().PC_NEW_SPREADSHEET}")

            try:
                gs_connect2 = PCGoogleSheet(creds_json=Setting().CREEDS_FILE_NAME, sheet=Setting().PC_NEW_SHEET,
                                            spreadsheet=Setting().PC_NEW_SPREADSHEET2)
                await gs_connect2.add_data_to_count_list(dict_data=data_to_update_from_table, index_row='wild')
                await gs_connect2.test_update(data_to_update=list_metawilds_data_to_update_from_table, header_id="Наборы")
                await gs_connect2.add_current_time(current_time=current_time)
                print(f"Данные в таблице {Setting().PC_NEW_SPREADSHEET2}, лист Сводка(auto) обновлены")
            except Exception as e:
                print(e, f"[ERROR] Ошибка актуализации данных по сводке в таблице {Setting().PC_NEW_SPREADSHEET2}")

    async def last_current_assembly_tasks(self):
        # не используется
        data_to_update = []
        async with Database() as connection:
            status_assembly_task = StatusAssemblyTaskTable(db=connection)
            results = await status_assembly_task.get_last_assembly_tasks()

            for res in results:
                account = res['account']
                task_id = res['task_id']
                wild = res['local_vendor_code']
                wb_status = res['wb_status']
                supplier_status = res['supplier_status']
                wb_created_at = str(res['wb_created_at'])

                data_to_update.append(
                    {'id': task_id,
                     'wild': wild,
                     'Дата': wb_created_at,
                     'Статус WB': wb_status,
                     'Статус продавца': supplier_status,
                     'Стадия': what_stage(wb_status, supplier_status),
                     'ЛК': account,
                     'Прошло часов': elapsed_number_of_hours(wb_created_at)},
                )
        print("Отформатировали данные для обновления в таблице")
        gs_connect = PCGoogleSheet(creds_json=Setting().CREEDS_FILE_NAME, sheet=Setting().ASSEMBLY_TASK_SHEET,
                                   spreadsheet=Setting().HANGING_SPREADSHEET)
        await gs_connect.test_update(data_to_update=data_to_update)

    async def sum_assembly_task_status(self):
        state_data_to_update = []
        hours_data_to_update = []
        async with Database() as connection:
            status_assembly_task = StatusAssemblyTaskTable(db=connection)
            db_state_result = await status_assembly_task.get_group_state_data_by_wild()
            db_hours_result = await status_assembly_task.get_group_hours_data_by_wild()
            for res in db_state_result:
                state_data_to_update.append(
                    {
                        "ЛК": res['account'],
                        "wild": res['local_vendor_code'],
                        "Новые": res['new_assembly_t'],
                        "На сборке": res['on_assembly'],
                        "В доставке": res['in_delivery'],
                        "Отменен": res['canceled_count'],
                        "Отсортирован": res['sorted_count']
                    }
                )
            for res in db_hours_result:
                hours_data_to_update.append(
                    {
                        "ЛК": res['account'],
                        "wild": res['local_vendor_code'],
                        "24 - 48": int(res['24-48']),
                        "48 - 72": int(res['48-72']),
                        "72 - 96": int(res['72-96']),
                        "96 - 120": int(res['96-120']),
                        "120 - 144": int(res['120-144']),
                        "144 - 168": int(res['144-168']),
                        "168 - 192": int(res['168-192']),
                        "192 - 216": int(res['192-216']),
                        "216 - 240": int(res['216-240'])
                    }
                )
        gs_connect_state = PCGoogleSheet(creds_json=Setting().CREEDS_FILE_NAME, sheet="Сборочные задания. СОСТОЯНИЕ (auto)",
                                         spreadsheet=Setting().HANGING_SPREADSHEET)
        gs_connect_hours = PCGoogleSheet(creds_json=Setting().CREEDS_FILE_NAME, sheet="Сборочные задания.ЧАСЫ(auto)",
                                         spreadsheet=Setting().HANGING_SPREADSHEET)
        await gs_connect_state.update_data_by_wild_and_account(data_to_update=state_data_to_update)
        await gs_connect_hours.update_data_by_wild_and_account(data_to_update=hours_data_to_update)

    async def check_metawild(self):
        gs_service = PCGoogleSheet(creds_json=Setting().CREEDS_FILE_NAME, sheet="Расчет по наборам",
                                   spreadsheet=Setting().PC_NEW_SPREADSHEET)
        result = await gs_service.get_metawild_data()
        return result


async def test3():
    test = AssemblyTaskService()
    await test.add_assembly_tasks_by_wild_from_table()
    # await test.add_assembly_tasks_by_wild_from_table()
    # test = Service()
    # await test.get_data_by_return_goods()

#
# asyncio.run(test3())
