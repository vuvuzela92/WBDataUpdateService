import asyncio
import datetime

from DATABASE.database import Database
from DATABASE.postgresql.repositories.accurate_net_profit_data import AccurateNetProfitTable
from utils import exclude_articles
from logger import app_logger as logger


class AccurateNetProfitDataService:
    async def add_data_in_db_psql(self, psql_data_update, net_profit_time, nm_ids_table_data):

        async with Database() as connection:
            accurate_net_profit_table = AccurateNetProfitTable(db=connection)

            logger.info("Смотрим данные в psql_data_update")
            for date, psql_data in psql_data_update.items():
                # todo отфильтровать данные из psql_data для актуализации данных в чп
                filter_psql_data = exclude_articles(alpha_articles_data=nm_ids_table_data,
                                                    betta_articles_data=psql_data)
                nm_ids_list = list(filter_psql_data.keys())
                logger.info("Запрос по новым артикулам")
                psql_new_nm_ids = await accurate_net_profit_table.check_nm_ids(nm_ids=nm_ids_list, account=None,
                                                                               date=date)
                logger.info(f"новые артикулы которых нет в таблице accurate_net_profit_data: {psql_new_nm_ids}")
                if psql_new_nm_ids:  # добавляем новые артикулы в бд psql
                    # если новых артикулов нет в таблице net_profit, то будут добавлены
                    await accurate_net_profit_table.add_new_article_net_profit_data(time=net_profit_time,
                                                                                    data=filter_psql_data,
                                                                                    nm_ids_net_profit=nm_ids_table_data,
                                                                                    new_nm_ids=psql_new_nm_ids)
                    logger.info("артикулы в бд таблицы accurate_net_profit_table актуализированы")

                # актуализируем информацию по полученному с таблицы чп по артикулам
                await accurate_net_profit_table.update_net_profit_data(time=net_profit_time,
                                                                       response_data=filter_psql_data,
                                                                       nm_ids_table_data=nm_ids_table_data,
                                                                       date=date)
                logger.info("актуализированы данные в бд таблицы accurate_net_profit_data")

                logger.info("Актуализация данных в бд с таблицы accurate_net_profit_data")
                await accurate_net_profit_table.get_net_profit_by_date(date=date)
                logger.info("Успешно")
                # formatted_result = {}
                # for record in result_som_net_profit_data:
                #     article_id = record['article_id']
                #     sum_value = record['sum_snp']
                #     date_obj = datetime.datetime.strptime(date, "%Y-%m-%d")
                #
                #     formatted_date_str = date_obj.strftime("%d.%m")
                #     formatted_result[article_id] = {formatted_date_str: int(sum_value)}
                # print("[INFO] Обновляем данные по сумме ЧП в листе MAIN")
                # self.gs_service_revenue_connect.update_revenue_rows(data_json=formatted_result)
                # print("данные по ЧП актуализированы")

    async def get_sum_net_profit_by_date(self, date, connection) -> dict:
        anp_data = AccurateNetProfitTable(db=connection)
        sum_net_profit_data = await anp_data.get_sum_net_profit_by_date(date=str(date))
        snp_by_article_dict = {}
        formated_date = datetime.datetime.strftime(date, "%d.%m")
        for res in sum_net_profit_data:
            article = res['article_id']
            snp = int(res['sum_snp'])
            snp_by_article_dict[article] = {formated_date: snp}
        return snp_by_article_dict

    async def get_net_profit_data_by_article(self, date, articles):
        # date = '2025-01-27'
        # articles = [238875938, 159024467, 174984599, 168509467, 147224620, 238878320, 150681378, 174224753, 159024295, 174984596, 178773974]
        async with Database() as connection:
            accurate_net_profit_data = AccurateNetProfitTable(db=connection)
            await accurate_net_profit_data.get_all_data_by_articles_and_date(date=date, articles=articles)

    async def actualize_net_profit_data_in_db(self, orders_by_article, date):
        """Функция актуализации данных по заказам из таблицы accurate_net_profit_data"""
        async with Database() as connection:
            accurate_net_profit_data = AccurateNetProfitTable(db=connection)
            database_result = await accurate_net_profit_data.get_orders_data_by_article_from_date(date=date)
            data_to_edit_net_profit = {
                "add": {}, "reduce": {}, "reset": {}
            }
            for i in database_result:
                article_db = i['article_id']
                orders_db = i['sum_orders']
                database_article_data = orders_by_article.get(article_db, None)
                # оцениваем есть ли артикул в ответе бд
                if database_article_data is not None:
                    orders_resp = orders_by_article[article_db]['orders_count']
                    # смотрим есть ли разница в цифрах заказов
                    if max(orders_resp, orders_db) != min(orders_resp, orders_db):
                        if orders_db > orders_resp and orders_resp != 0:
                            logger.info("orders_db > orders_resp")
                            logger.info(
                                f"article_db : {article_db}, orders_db : {orders_db}, orders_resp : {orders_resp}")
                            data_to_edit_net_profit['reduce'][article_db] = orders_db - orders_resp
                        if orders_resp > orders_db:
                            logger.info("orders_resp > orders_db")
                            logger.info(
                                f"article_db : {article_db}, orders_resp : {orders_resp}, orders_db : {orders_db}")
                            data_to_edit_net_profit['add'][article_db] = orders_resp - orders_db
                        if orders_resp == 0:
                            data_to_edit_net_profit['reset'][article_db] = 0
            to_get_data_db_by_articles = [*data_to_edit_net_profit['add'], *data_to_edit_net_profit['reduce'],
                                          *data_to_edit_net_profit['reset']]
            if to_get_data_db_by_articles:
                to_edit_orders = await accurate_net_profit_data.get_all_data_by_articles_and_date(date=date,
                                                                                                  articles=to_get_data_db_by_articles)
                to_edit_orders_dict = {}
                for npd in to_edit_orders:
                    id = npd['id']
                    article_id = npd['article_id']
                    created_at = npd['created_at']
                    orders = npd['orders']
                    if article_id not in to_edit_orders_dict:
                        to_edit_orders_dict[article_id] = {}
                    to_edit_orders_dict[article_id][created_at] = {
                        'id': id,
                        'article_id': article_id,
                        'orders': orders
                    }

                logger.info(f"data_to_edit_net_profit : {data_to_edit_net_profit}")
                logger.info(f"to_edit_orders_dict : {to_edit_orders_dict}")
                data_to_update = []  # список с id конкретной строки из таблицы и числом на изменение orders [(id, new_orders)...]
                for reaction, edit_data in data_to_edit_net_profit.items():
                    for article, edit_num in edit_data.items():
                        articles_data = to_edit_orders_dict.get(article)
                        sorted_articles_data = sorted(articles_data)

                        if reaction == "reduce":  # блок условий на понижение кол. заказов по артикулам
                            key_date = sorted_articles_data[-1]
                            orders_by_id = articles_data[key_date]['orders']
                            table_string_id = articles_data[key_date]['id']
                            #  сравниваем число, которым нужно понизить количество заказов с числом заказов, которые мы получили с бд
                            if edit_num <= orders_by_id:
                                new_orders = orders_by_id - edit_num
                                data_to_update.append(
                                    (table_string_id, new_orders)
                                )
                            #  если edit_num больше orders_by_id
                            if edit_num > orders_by_id:
                                num_to_edit_orders = edit_num
                                for i in range(1, len(sorted_articles_data) + 1):
                                    key_date = sorted_articles_data[-i]
                                    orders_by_id = articles_data[key_date]['orders']
                                    table_string_id = articles_data[key_date]['id']
                                    if num_to_edit_orders > orders_by_id:
                                        num_to_edit_orders -= orders_by_id
                                        data_to_update.append(
                                            (table_string_id, 0)
                                        )
                                    elif orders_by_id >= num_to_edit_orders:
                                        new_orders = orders_by_id - num_to_edit_orders
                                        data_to_update.append(
                                            (table_string_id, new_orders)
                                        )
                                        break
                        if reaction == "add":  # блок условий на повышение кол. заказов по артикулам за день
                            key_date = sorted_articles_data[-1]
                            orders_by_id = articles_data[key_date]['orders']
                            table_string_id = articles_data[key_date]['id']
                            data_to_update.append(
                                (table_string_id, orders_by_id + edit_num))

                        if reaction == "reset":  # блок условий на обнуление заказов в бд таблицы
                            for date_key, orders_data in articles_data.items():
                                table_string_id = orders_data['id']
                                data_to_update.append(
                                    (table_string_id, 0))

                logger.info(f"data_to_update : {data_to_update}")
                await accurate_net_profit_data.update_data_by_id(update_data=data_to_update)
                logger.info("Данные в бд по заказам в таблице accurate_net_profit_data обновлены")
