import datetime
import asyncio

from DATABASE.postgresql.repositories.accurate_net_profit_data import AccurateNetProfitTable
from DATABASE.postgresql.repositories.article import ArticleTable
from DATABASE.postgresql.repositories.card_data import CardData
from SERVICE.accurate_net_profit_data import AccurateNetProfitDataService
from SERVICE.accurate_npd_purchase_calculation import AccurateNetProfitPurchaseCalculationService
from SERVICE.article import ArticleService
from SERVICE.card_data import CardDataService
from SERVICE.net_profit_from_sales import NetProfitFromSalesService
from SERVICE.orders_revenues import OrdersRevenuesService
from SERVICE.sales import SalesService
from settings import get_wb_tokens, Setting
from utils import merge_dicts, calculate_sum_for_logistic, get_dates_by_num, net_profit_calculation

from googlesheet import PCGoogleSheet, update_columns_in_purchase_calculation

from APIWildberries.content import ListOfCardsContent
from APIWildberries.marketplace import LeftoversMarketplace, WarehouseMarketplaceWB
from APIWildberries.prices_and_discounts import ListOfGoodsPricesAndDiscounts
from APIWildberries.tariffs import CommissionTariffs
from APIWildberries.analytics import AnalyticsNMReport, AnalyticsWarehouseLimits

from DATABASE.database import Database

from DATABASE.postgresql.repositories.net_profit_from_sales import NetProfitFromSalesTable
from DATABASE.postgresql.repositories.cost_price import CostPriceTable

from logger import app_logger as logger


class Service:

    async def update_price_discount_data(self):
        card_data_service = CardDataService()
        price_discount_data_to_update = await card_data_service.get_price_discount_data()
        logger.info(f"price_discount_data_to_update : {price_discount_data_to_update}")

        gs_connect_orders_table = PCGoogleSheet(
            spreadsheet=Setting().SPREADSHEET,
            sheet=Setting().ORDERS_SHEET,
            creds_json=Setting().CREEDS_FILE_NAME
        )

        gs_connect_sales_table = PCGoogleSheet(
            spreadsheet=Setting().SPREADSHEET,
            sheet=Setting().SHEET,
            creds_json=Setting().CREEDS_FILE_NAME
        )
        logger.info("Актуализация данных по цена в таблицах Условного расчета")
        await gs_connect_orders_table.update_revenue_rows(data_json=price_discount_data_to_update)
        await gs_connect_sales_table.update_revenue_rows(data_json=price_discount_data_to_update)
        logger.info("Актуализация данных по цена в таблицах Условного расчета завершена")

    async def actualize_card_data_in_db(self):
        """Обновление состояния данных карточек по всем кабинетам"""
        logger.info("Обновление состояния данных карточек по всем кабинетам в бд")
        time_start = datetime.datetime.today()
        account_articles = PCGoogleSheet(
            spreadsheet=Setting().UNIT_SPREADSHEET,
            sheet=Setting().UNIT_SHEET,
            creds_json=Setting().CREEDS_FILE_NAME
        ).create_lk_articles_list()
        tasks = []
        for account, nm_ids in account_articles.items():
            tokens = await get_wb_tokens()
            token = tokens[account.capitalize()]
            task = asyncio.create_task(self.get_actually_data_by_account(
                token=token,
                account=account,
                articles=nm_ids
            ))
            tasks.append(task)

        together_results = await asyncio.gather(*tasks)

        to_update_card_data = []
        to_update_article = []
        current_time = datetime.datetime.today()
        for results in together_results:
            for article, card_data in results.items():
                try:
                    to_update_article.append(
                        (article, card_data['account'], card_data['local_vendor_code'], card_data['vendor_code'])
                    )
                    to_update_card_data.append(
                        (article, card_data.get('barcode', None), card_data.get('commission_wb', None),
                         card_data.get('discount', None),
                         card_data.get('height', None), card_data.get('length', None),
                         card_data.get('logistic_from_wb_wh_to_opp', None), card_data.get('photo_link', None),
                         card_data.get('price', None),
                         card_data.get('subject_name', None), card_data.get('width', None),
                         current_time)
                    )
                except KeyError as e:
                    logger.error(f"Error in -func actualize_card_data_in_db {article} : {e}")
        async with Database() as connection:
            async with connection.transaction():
                card_data_db = CardData(db=connection)
                article = ArticleTable(db=connection)
                await article.update_article_data(data=to_update_article)
                await card_data_db.update_card_data(data=to_update_card_data)

        logger.info(
            f"Обновление состояния данных карточек по всем кабинетам в бд завершено."
            f" Время выполнения: {datetime.datetime.today() - time_start}")

    async def actualize_net_profit_and_orders_revenues_data(self):
        accurate_npd_service = AccurateNetProfitDataService()
        orders_revenues = OrdersRevenuesService()
        gs_service_main = PCGoogleSheet(
            spreadsheet=Setting().UNIT_SPREADSHEET,
            sheet=Setting().UNIT_SHEET,
            creds_json=Setting().CREEDS_FILE_NAME
        )
        current_time = datetime.datetime.now().time()
        np_column_name = "Чистая прибыль 1ед."
        articles_net_profits_data_by_account = gs_service_main.create_lk_articles_dict(
            np_column_name=np_column_name)  # смотрим текущее чп по артикулам
        articles_net_profits_data = {k: v for inner_dict in articles_net_profits_data_by_account.values() for k, v in
                                     inner_dict.items()}
        funnel_per_day = {}
        for days_ago in range(1):
            date_datetime, yesterday_begin_date, yesterday_end_date = get_dates_by_num(days_ago=days_ago)
            ready_orders_revenues_data = await orders_revenues.get_all_account_orders_revenues_data_by_day(
                yesterday_begin_date=yesterday_begin_date,
                yesterday_end_date=yesterday_end_date)
            if ready_orders_revenues_data:
                funnel_per_day[str(date_datetime.date())] = ready_orders_revenues_data
                async with Database() as connection:
                    # актуализация данных по выручке и количеству заказов
                    logger.info("Обновляем данные по воронке продаж в бд orders_revenues таблице")
                    await orders_revenues.update_orders_revenues_data_in_db(orders_revenue_data=ready_orders_revenues_data,
                                                                            db=connection)
            if funnel_per_day:
                await accurate_npd_service.add_data_in_db_psql(net_profit_time=current_time, psql_data_update=funnel_per_day,
                                                               nm_ids_table_data=articles_net_profits_data)

    async def recalculations_actualize_net_profit_data_and_revenues_orders(self, days_ago):
        """Актуализация данных по выручке с воронки, заказам, поправка чистой прибыли по заказам (accurate_net_profit_data, orders_revenues)"""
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
        # TODO Уточнить по поводу логирования дат
        logger.info(f"yesterday_begin_date : {yesterday_begin_date}")
        logger.info(f"yesterday_end_date : {yesterday_end_date}")
        logger.info(f"start_of_yesterday : {start_of_yesterday.date()}")
        tasks = []
        orders_revenues = OrdersRevenuesService()
        for account, token in api_tokens.items():
            logger.info(f"account.capitalize : {account.capitalize()}")
            nm_ids = nm_ids_by_account[account.upper()]
            task = asyncio.create_task(
                orders_revenues.get_orders_revenues_data_by_wb(nm_ids=nm_ids, account=account, token=token,
                                                               begin_date=yesterday_begin_date,
                                                               end_date=yesterday_end_date))
            tasks.append(task)
        together_result = await asyncio.gather(*tasks)

        ready_orders_revenues_data = {}

        for res in together_result:
            ready_orders_revenues_data.update(res)

        accurate_npd = AccurateNetProfitDataService()
        # актуализация данных в бд таблицы accurate_net_profit_data столбец orders
        await accurate_npd.actualize_net_profit_data_in_db(date=str(start_of_yesterday.date()),
                                                           orders_by_article=ready_orders_revenues_data)
        # pprint(ready_orders_revenues_data)
        logger.info(f"len(ready_orders_revenues_data) : {len(ready_orders_revenues_data)}")
        formated_date_revenue_header = datetime.datetime.strftime(start_of_yesterday.date(), "%d-%m-%Y")
        formated_date_order_header = datetime.datetime.strftime(start_of_yesterday.date(), "%d.%m")
        read_data_to_update_gsheet_unit = {
            "unit_data": {}, "orders_data": {}
        }
        async with Database() as connection:
            # актуализация данных по выручке и количеству заказов
            await orders_revenues.update_orders_revenues_data_in_db(orders_revenue_data=ready_orders_revenues_data,
                                                                    db=connection)
            # получение чистой прибыли по артикулу в виде словаря за конкретный день
            snp_by_article_dict = await accurate_npd.get_sum_net_profit_by_date(date=start_of_yesterday.date(),
                                                                                connection=connection)
            for article, date_snp_data in snp_by_article_dict.items():
                funnel_data_by_article = ready_orders_revenues_data.get(article, None)
                # данными по сумме ЧП и заголовок дня для Unit'ки
                read_data_to_update_gsheet_unit['unit_data'][article] = date_snp_data
                if funnel_data_by_article is not None:
                    # данные по выручке с заголовком дня для Unit'ки
                    read_data_to_update_gsheet_unit['unit_data'][article].update(
                        {formated_date_revenue_header: funnel_data_by_article['orders_sum_rub']}
                    )
                    # данными по заказам за заголовок дня для листа "Количество заказов"
                    read_data_to_update_gsheet_unit['orders_data'][article] = {
                        formated_date_order_header: funnel_data_by_article['orders_count']}

        return read_data_to_update_gsheet_unit

    async def get_full_quantity_from_mp_warehouse(self, article_data):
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
            logger.info(f"res : {res}")

    async def get_data_by_return_goods(self):
        api_tokens = await get_wb_tokens()
        date_to = datetime.datetime.today().date()
        date_from = date_to - datetime.timedelta(days=31)
        logger.info(f"date_to : {date_to}")
        logger.info(f"date_from : {date_from}")
        tasks = []
        for account, token in api_tokens.items():
            logger.info(f"account : {account}")
            analytics = AnalyticsNMReport(token=token)
            task = asyncio.create_task(analytics.get_return_goods_data(date_from=str(date_from), date_to=str(date_to)))
            tasks.append(task)

        together_result = await asyncio.gather(*tasks)
        all_statuses = set()
        all_count_data = []
        for results in together_result:
            # pprint(results)
            logger.info(f"Количество данны: {len(results)}")
            for res in results['report']:
                # pprint(res)
                all_statuses.add(res['status'])
                if res['status'] not in ("Выдано", "В пути в пвз"):
                    all_count_data.append(res)
        # TODO Уточнить по поводу логирования
        logger.info(f"all_count_data : {all_count_data}")
        logger.info(f"all_statuses : {all_statuses}")
        logger.info(f"len(all_count_data) : {len(all_count_data)}")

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
              skus, photo_link, logistic_from_wb_wh_to_opp, commission_wb, price, discount, subject_name,
        """
        wb_api_content = ListOfCardsContent(token=token)
        wb_api_price_and_discount = ListOfGoodsPricesAndDiscounts(token=token)
        commission_traffics = CommissionTariffs(token=token)

        task1 = wb_api_content.get_list_of_cards_async(nm_ids_list=articles, limit=100, account=account)
        # task1 = wb_api_content.get_all_list_of_cards_async(account=account) # получение всех карточек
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
                    for_one_liter=float(current_tariffs_data["boxDeliveryBase"].replace(',', '.')),
                    next_liters=float(current_tariffs_data["boxDeliveryLiter"].replace(',', '.')),
                    height=int(data['height']),
                    length=int(data['length']),
                    width=int(data['width']), )
                # добавляем результат вычислений в итоговые данные
                data["logistic_from_wb_wh_to_opp"] = result_log_value
            else:
                logger.info(f"article : {article}, data : {data}")
        # получение комиссии WB
        subject_commissions = await commission_traffics.get_commission_on_subject_async(subject_names=subject_names)
        for card in merge_json_data.values():
            if subject_commissions is not None:
                for sc in subject_commissions.items():
                    if "subject_name" in card and sc[0] == card["subject_name"]:
                        card["commission_wb"] = sc[1]
        return merge_json_data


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


async def test2():
    gs_connect = PCGoogleSheet(
        spreadsheet=Setting().SPREADSHEET,
        sheet=Setting().SHEET,
        creds_json=Setting().CREEDS_FILE_NAME
    )
    logger.info("попытка очистки строк")
    await gs_connect.clean_rows_save_formulas()
    logger.info("очистка завершена")


# todo перенести в service
async def add_buyouts_count():
    yesterday = datetime.datetime.today().date() - datetime.timedelta(days=1)
    # 30 дней назад
    thirty_days_ag = yesterday - datetime.timedelta(days=45)
    # TODO Уточнить по поводу логирования дат
    logger.info(f"yesterday : {yesterday}")
    logger.info(f"thirty_days_ag : {thirty_days_ag}")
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
        logger.info(f"len(test_result_db) : {len(test_result_db)}")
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

    logger.info(f"result : {result}, len(result) : {len(result)}")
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
    logger.info("Данные по выкупам обновлены в таблице")

    # todo проверка вчерашней даты page'в таблице


async def test123():
    service = Service()
    # Актуализируем данные в бд по заказам и выручке в таблицах с чп и воронке продаж. Собираем данные для актуализации их в гугл таблицах
    result_to_update = await service.recalculations_actualize_net_profit_data_and_revenues_orders(days_ago=1)

    logger.info("Актуализируем данные по ЧП и выручке в листе MAIN")
    gs_service_main = PCGoogleSheet(
        spreadsheet=Setting().UNIT_SPREADSHEET,
        sheet=Setting().UNIT_SHEET,
        creds_json=Setting().CREEDS_FILE_NAME
    )
    await gs_service_main.update_revenue_rows(result_to_update['unit_data'])

    logger.info("Актуализируем данные по заказам в листе Количество заказов")
    gs_service_orders = PCGoogleSheet(
        spreadsheet=Setting().UNIT_SPREADSHEET,
        sheet=Setting().UNIT_ORDERS_COUNT_SHEET,
        creds_json=Setting().CREEDS_FILE_NAME
    )
    await gs_service_orders.update_revenue_rows(result_to_update['orders_data'])
