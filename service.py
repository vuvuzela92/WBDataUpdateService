import datetime
import asyncio
from pprint import pprint

import aiohttp

from DATABASE.postgresql.models.cost_price import CostPriceDBContainer
from DATABASE.postgresql.repositories.accurate_net_profit_data import AccurateNetProfitTable
from DATABASE.postgresql.repositories.assembly_task import AssemblyTaskTable
from DATABASE.postgresql.repositories.article import ArticleTable
from DATABASE.postgresql.repositories.card_data import CardData
from DATABASE.postgresql.repositories.current_real_fbs_stocks_qty import CurrentRealFbsStocksQuantity
from DATABASE.postgresql.repositories.current_stocks_quantity import CurrentStocksQuantity
from DATABASE.postgresql.repositories.unit_economics import UnitEconomicsTable
from SERVICE.accurate_net_profit_data import AccurateNetProfitDataService
from SERVICE.accurate_npd_purchase_calculation import AccurateNetProfitPurchaseCalculationService
from SERVICE.article import ArticleService
from SERVICE.card_data import CardDataService
from SERVICE.net_profit_from_sales import NetProfitFromSalesService
from SERVICE.orders_revenues import OrdersRevenuesService
from SERVICE.sales import SalesService
from settings import get_wb_tokens, Setting
from utils import merge_dicts, calculate_sum_for_logistic, get_dates_by_num, net_profit_calculation, convert_to_moscow_date, add_data_from_warehouse

from googlesheet import PCGoogleSheet, update_columns_in_purchase_calculation

from APIWildberries.content import ListOfCardsContent
from APIWildberries.marketplace import LeftoversMarketplace, WarehouseMarketplaceWB, SupplyFulfillmentBySeller
from APIWildberries.prices_and_discounts import ListOfGoodsPricesAndDiscounts
from APIWildberries.tariffs import CommissionTariffs
from APIWildberries.analytics import AnalyticsNMReport, AnalyticsWarehouseLimits

from DATABASE.database import Database

from DATABASE.postgresql.repositories.net_profit_from_sales import NetProfitFromSalesTable
from DATABASE.postgresql.repositories.cost_price import CostPriceTable

from infrastructure.API.wildberries.content.cards import CardsWBAPI
from infrastructure.API.wildberries.content.schemes.card import Card

from logger import app_logger as logger


class Service:

    async def get_data_from_db(self):
        async with Database() as db:
            async with db.acquire() as connection:
                assembly_task = await AssemblyTaskTable(db=connection).get_hanging_assembly_task()

            # Валидируем и преобразуем данные
            validated_data = []
            for record in assembly_task:
                # Проверяем обязательные поля
                if (record['local_vendor_code'] is not None and
                        record['created_at_wb'] is not None and
                        record['order_id'] is not None):

                    # Рассчитываем hours_passed
                    current_time = datetime.datetime.now(datetime.timezone.utc)
                    created_at_wb = record['created_at_wb']

                    if isinstance(created_at_wb, datetime.datetime):
                        if created_at_wb.tzinfo is None:
                            created_at_wb = created_at_wb.replace(tzinfo=datetime.timezone.utc)

                        time_diff = current_time - created_at_wb
                        hours_passed = round(time_diff.total_seconds() / 3600, 2)
                    else:
                        # Если время не в правильном формате, пропускаем запись
                        continue

                    validated_data.append({
                        'wild': record['local_vendor_code'],
                        'hours_passed': hours_passed,
                        'order_id': record['order_id']
                    })

            return validated_data

    async def get_and_add_in_gc(self):
        result = await self.get_data_from_db()

        pc_connect = PCGoogleSheet(creds_json=Setting().CREEDS_FILE_NAME, sheet="макс_часы2",
                                   spreadsheet="Расчет закупки Россия")

        pc_connect.insert_assembly_data_with_formatting(result)

    async def get_all_barcodes_by_article(self):
        tokens = await get_wb_tokens()
        token = tokens['Вектор']
        list_of_cards_content = ListOfCardsContent(token=token)
        all_data = await list_of_cards_content.get_all_list_of_cards_async()
        all_barcodes = []
        more_than_one_barcode = {}
        # pprint(all_data)
        for article, article_data in all_data.items():
            if len(article_data['skus']) > 1:
                more_than_one_barcode[article] = article_data['skus']
                all_barcodes.extend(article_data['skus'])
        pprint(more_than_one_barcode)
        print(len(set(all_barcodes)))
        print(len(more_than_one_barcode))

        # todo получение остатков
        warehouses = WarehouseMarketplaceWB(token=token)
        barcodes_quantity = LeftoversMarketplace(token=token)

        for warehouse_id in warehouses.get_account_warehouse():
            bqs_result = barcodes_quantity.get_amount_from_warehouses(
                warehouse_id=warehouse_id['id'],
                barcodes=all_barcodes)
            pprint(bqs_result)

        barcodes_by_article_qty_result = {}
        for data in bqs_result:
            barcode = data['Баркод']
            qty = data['остаток']
            for article, article_data in more_than_one_barcode.items():
                if barcode in article_data:
                    if article not in barcodes_by_article_qty_result:
                        barcodes_by_article_qty_result[article] = {}
                    barcodes_by_article_qty_result[article][barcode] = qty
        pprint(barcodes_by_article_qty_result)

    async def actualize_manager_bindings(self):
        """Актуализация информации по привязанным к артикулу менеджеров: не участвует в авто-актуализации"""
        gs_connect = PCGoogleSheet(
            spreadsheet=Setting().UNIT_SPREADSHEET,
            sheet=Setting().UNIT_SHEET,
            creds_json=Setting().CREEDS_FILE_NAME)
        article_managers = gs_connect.get_article_managers()
        pprint(article_managers)
        async with Database() as db:
            async with db.acquire() as conn:
                card_data = CardData(conn)
                await card_data.update_managers(data=article_managers)

    async def actualize_data_by_real_stocks_qty(self):
        start = datetime.datetime.today()
        gs_stocks_data = await PCGoogleSheet(
            spreadsheet=Setting().UNIT_SPREADSHEET,
            sheet=Setting().FBS_REAL_STOCKS_QTY_SHEET,
            creds_json=Setting().CREEDS_FILE_NAME).get_wild_stocks_data()
        async with Database() as db:
            async with db.acquire() as connection:
                current_real_fbs_stocks_qty = CurrentRealFbsStocksQuantity(db=connection)
                await current_real_fbs_stocks_qty.update_data(gs_stocks_data)
        print(datetime.datetime.today() - start)

    async def add_in_db_actually_data_by_qty(self):
        logger.info(f"[INFO] {datetime.datetime.now()} актуализируем данные по остаткам в BD Postgresql")
        # получение баркодов и артикулов из бд
        async with Database() as db:
            async with db.acquire() as connection:
                lk_barcodes_articles = await CardData(db=connection).get_lk_barcodes_articles()

        lk_barcodes_articles = CardData.lk_barcodes_articles_dict(lk_barcodes_articles)

        # получаем настроечный лист из гугл таблицы
        gs_connect_warehouses_info = await PCGoogleSheet(
            spreadsheet=Setting().UNIT_SPREADSHEET,
            sheet=Setting().WAREHOUSE_INFO_LIST,
            creds_json=Setting().CREEDS_FILE_NAME).get_warehouses_info()

        #  со всех кабинетов получаем состояние по остаткам
        logger.info(f"warehouse_info : {gs_connect_warehouses_info}")
        tasks_qty = []
        tasks_virtual_qty = []
        tokens = await get_wb_tokens()
        for account, data in lk_barcodes_articles.items():
            token = tokens[account.capitalize()]
            task = asyncio.create_task(
                self.get_qty_data_by_account(account=account, data=data, warehouses_info=gs_connect_warehouses_info,
                                             token=token))
            tasks_qty.append(task)
            task_2 = asyncio.create_task(
                self.get_actually_virtual_qty(account=account, data=data, token=token)
            )
            tasks_virtual_qty.append(task_2)
        together_qty_result = await asyncio.gather(*tasks_qty, return_exceptions=True)
        together_virtual_qty_result = await asyncio.gather(*tasks_virtual_qty, return_exceptions=True)
        articles_qty_wb = {}  # результат данных по отслеживаемым регионам\складам
        untracked_warehouses = {}  # результат данных по неотслеживаемым складам и сумма остаток
        for tr in together_qty_result:
            articles_qty_wb.update(tr['articles_qty_wb'])
            for key, value in tr['untracked_warehouses'].items():
                # untracked_warehouses[key] = untracked_warehouses.get(key, 0) + value
                if key not in untracked_warehouses:
                    untracked_warehouses[key] = {"ОСТАТКИ": value}
                untracked_warehouses[key]["ОСТАТКИ"] += value

        virtual_qty_data = {}
        for tr_virtual in together_virtual_qty_result:
            virtual_qty_data.update(tr_virtual)

        merge_qty_data = merge_dicts(articles_qty_wb, virtual_qty_data)
        data_to_update = []
        current_time = datetime.datetime.today()

        for article, quantity_data in merge_qty_data.items():
            barcode = quantity_data.pop('barcode')
            for quantity_type, quantity in quantity_data.items():
                data_to_update.append(
                    (article, barcode, quantity_type, quantity, current_time)
                )
        # # запись данных в бд
        async with Database() as db:
            async with db.acquire() as connection:
                current_stocks_quantity = CurrentStocksQuantity(db=connection)
                await current_stocks_quantity.update_quantity_data(data=data_to_update)
        logger.info(f"{len(data_to_update)}: строк для обновления в бд по остаткам")

    async def get_qty_data_by_account(self, account, data, token, warehouses_info):
        wh_analytics = AnalyticsWarehouseLimits(token=token)

        barcodes_set = set(data.keys())  # баркоды по аккаунту с таблицы
        articles_qty_wb = {}
        untracked_warehouses = {}
        task_id = await wh_analytics.create_report()
        wb_warehouse_qty = await wh_analytics.check_data_by_task_id(task_id=task_id)

        if task_id is not None and len(wb_warehouse_qty) > 0:
            if wb_warehouse_qty:  # собираем остатки со складов WB
                return self.get_articles_qty_wb(account=account, barcodes_set=barcodes_set, wb_warehouse_qty=wb_warehouse_qty,
                                                warehouses_info=warehouses_info, data=data)
        return {"articles_qty_wb": articles_qty_wb, "untracked_warehouses": untracked_warehouses}

    @staticmethod
    def get_articles_qty_wb(wb_warehouse_qty, barcodes_set, data, warehouses_info, account):
        articles_qty_wb = {}
        untracked_warehouses = {}
        for qty_data in wb_warehouse_qty:
            try:  # почему-то начал отображать в данные по артикулам без ключа barcode
                if qty_data['barcode'] in barcodes_set:
                    barcode = qty_data['barcode']
                    article = data[barcode]
                    articles_qty_wb[article] = {
                        "ФБО": 0,
                        "Центральный": None,
                        "Южный": None,
                        "Северо-Кавказский": None,
                        "Приволжский": None,
                        "barcode": barcode
                    }
                    warehouses = qty_data['warehouses']

                    if len(warehouses) > 1:
                        for wh_data in warehouses:
                            warehouse_name = wh_data["warehouseName"]
                            if warehouse_name == "Всего находится на складах":
                                articles_qty_wb[article]['ФБО'] += wh_data['quantity']

                            if warehouse_name in warehouses_info:
                                region_name_by_warehouse = warehouses_info[wh_data["warehouseName"]]

                                if articles_qty_wb[article][region_name_by_warehouse] is None:
                                    articles_qty_wb[article][region_name_by_warehouse] = 0
                                articles_qty_wb[article][region_name_by_warehouse] += wh_data["quantity"]
                            else:
                                # сбор данных по остаткам складов которые не отслеживаются по регионам
                                if warehouse_name in ("Всего находится на складах", "В пути возвраты на склад WB",
                                                      "В пути до получателей"):
                                    continue
                                if warehouse_name not in untracked_warehouses:
                                    untracked_warehouses[warehouse_name] = 0
                                untracked_warehouses[warehouse_name] += wh_data["quantity"]
            except KeyError as e:
                logger.error(e)
                logger.info(account)
                logger.info(qty_data)
        return {"articles_qty_wb": articles_qty_wb, "untracked_warehouses": untracked_warehouses}

    async def get_actually_virtual_qty(self, account, data: dict, token):
        articles_qty_data = {}
        warehouses = WarehouseMarketplaceWB(token=token)
        barcodes_quantity = LeftoversMarketplace(token=token)

        for warehouse_id in warehouses.get_account_warehouse():
            bqs_result = barcodes_quantity.get_amount_from_warehouses(
                warehouse_id=warehouse_id['id'],
                barcodes=list(data.keys()))

            for qty_data in bqs_result:
                barcode = qty_data['Баркод']
                qty = qty_data['остаток']
                article = data.get(barcode, None)
                if article is not None:
                    articles_qty_data[article] = {"ФБС": qty, "barcode": barcode}
        return articles_qty_data

    async def update_price_discount_data(self):
        card_data_service = CardDataService()
        price_discount_data_to_update = await card_data_service.get_price_discount_data()
        logger.info(f"len_data: {len(price_discount_data_to_update)}")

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

        # получение словаря ЛК: артикулы из гугл таблицы
        # account_articles = PCGoogleSheet(
        #     spreadsheet=Setting().UNIT_SPREADSHEET,
        #     sheet=Setting().UNIT_SHEET,
        #     creds_json=Setting().CREEDS_FILE_NAME
        # ).create_lk_articles_list()


        # задачи по получению актуальных данных по карточкам товаров по аккаунтам
        tasks = []
        tokens = await get_wb_tokens()

        async with aiohttp.ClientSession() as session:
            for account, token in tokens.items():
                task = asyncio.create_task(self.get_actually_data_by_account(
                    token=token,
                    account=account,
                    session=session,
                ))

                tasks.append(task)

            together_results = await asyncio.gather(*tasks)

        to_update_card_data = []
        to_update_article = []
        to_update_unit_economics = []
        current_time = datetime.datetime.today()

        # получение закупочных цен из бд
        async with Database() as db:
            async with db.acquire() as conn:
                cost_price = await CostPriceTable(db=conn).get_current_data()
                cost_price_model = CostPriceDBContainer(cost_price)  # получение закупочной стоимости по wild

        # обработка полученных данных с кабинетов по карточкам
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
                         current_time, card_data['weight_brutto'], card_data.get('chrt_id', None),
                         card_data.get("wb_name", None), card_data.get("wb_description", None), 
                         card_data.get("vat_rate", None))
                    )
                    cost_price = cost_price_model.local_vendor_code.get(card_data['local_vendor_code'],
                                                                        None)  # получение закупочной стоимости
                    percent_by_tax = 8  # 💩плохая реализация #todo перенести данные в бд, вставка от запроса api, вставка значения по умолчанию
                    if cost_price is not None:
                        cost_price = cost_price.purchase_price
                    to_update_unit_economics.append(
                        (article, card_data.get('commission_wb', None),
                         card_data.get('discount', None),
                         card_data.get('logistic_from_wb_wh_to_opp', None),
                         card_data.get('price', None),
                         cost_price,
                         percent_by_tax,
                         current_time)
                    )
                except KeyError as e:
                    logger.warning(f"Error in -func actualize_card_data_in_db {article} : {e}")

        # обновление данных в БД
        async with Database() as db:
            async with db.acquire() as connection:
                async with connection.transaction():
                    card_data_db = CardData(db=connection)
                    article = ArticleTable(db=connection)
                    unit_economics = UnitEconomicsTable(db=connection)
                    await article.update_article_data(data=to_update_article)
                    await card_data_db.update_card_data(data=to_update_card_data)
                    await unit_economics.update_data(data=to_update_unit_economics)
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
                    await orders_revenues.update_orders_revenues_data_in_db(
                        orders_revenue_data=ready_orders_revenues_data,
                        db=connection)
            if funnel_per_day:
                await accurate_npd_service.add_data_in_db_psql(net_profit_time=current_time,
                                                               psql_data_update=funnel_per_day,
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
        # end_of_yesterday = start_of_yesterday + datetime.timedelta(days=1) - datetime.timedelta(seconds=1)
        end_of_yesterday = start_of_yesterday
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

    async def get_actually_data_by_account(
            self,
            account: str,
            token: str, 
            session: aiohttp.ClientSession,
    ):
        """Получение данных по кабинету:
              article_id, account, length, width, height, barcode, local_vendor_code, vendor_code,
              skus, photo_link, logistic_from_wb_wh_to_opp, commission_wb, price, discount, subject_name, chrt_id,
              wb_name, wb_description, vat_rate
        """

        wb_api_cards = CardsWBAPI(session=session, account_name=account)
        wb_api_price_and_discount = ListOfGoodsPricesAndDiscounts(token=token)
        commission_traffics = CommissionTariffs(token=token)

        all_cards = await wb_api_cards.get_all_cards()
        all_nm_ids = {card.nm_id for card in all_cards}

        async with asyncio.TaskGroup() as group:
            all_prices_discount_task = group.create_task(
                wb_api_price_and_discount.get_log_for_nm_ids_async(filter_nm_ids=list(all_nm_ids), account=account)
            )
            all_tariffes_task = group.create_task(commission_traffics.get_tariffs_box_from_marketplace_async())

        # полученые результаты клиентов
        all_prices_discount = all_prices_discount_task.result()
        all_tariffes = all_tariffes_task.result()


        # объединяем данные карточек с ценами и скидками
        merge_json_data = merge_dicts(all_prices_discount, all_cards)

        # список всех наименований предметов из карточек
        subject_names = set()  # итог всех полученных с карточек предметов
        
        # Расчет логистики к каждой карточке
        for article, data in merge_json_data.items():
            if "local_vendor_code" in data and data["local_vendor_code"] != "не найдено":
                subject_names.add(data["subject_name"])  # собираем множество с предметами
                result_log_value = calculate_sum_for_logistic(
                    # на лету считаем "Логистика от склада WB до ПВЗ"
                    for_one_liter=float(all_tariffes["boxDeliveryBase"].replace(',', '.')),
                    next_liters=float(all_tariffes["boxDeliveryLiter"].replace(',', '.')),
                    height=int(data['height']),
                    length=int(data['length']),
                    width=int(data['width']), )

                # добавляем результат вычислений в итоговые данные
                data["logistic_from_wb_wh_to_opp"] = result_log_value
            else:
                logger.info(f"article : {article}, data : {data}")
        # получение комиссии WB
        subject_commissions = None
        try:
            subject_commissions = await commission_traffics.get_commission_on_subject_async(subject_names=subject_names)
        except Exception as e:
            logger.error(e)
        
        # добавление информации о коммиссии ВБ ко всем карточкам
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

#
# async def test():
#     service = await Service().actualize_supply_data_in_db()
#
#
# asyncio.run(test())
