import datetime

from DATABASE.database import Database
from DATABASE.postgresql.repositories.accurate_npd_purchase_calculation import AccurateNetProfitPCTable
from googlesheet import PCGoogleSheet
from settings import Setting
from logger import app_logger as logger


class AccurateNetProfitPurchaseCalculationService:
    async def add_data_in_db_psql_purchase_calculation(self, psql_data_update, net_profit_time, nm_ids_table_data, db):
        try:
            accurate_net_profit_pc_table = AccurateNetProfitPCTable(db=db)
            logger.info("Смотрим данные в psql_data_update")
            for date, psql_data in psql_data_update.items():
                nm_ids_list = list(psql_data.keys())
                logger.info("Запрос по новым артикулам")
                psql_new_nm_ids = await accurate_net_profit_pc_table.check_nm_ids(nm_ids=nm_ids_list, account=None,
                                                                                  date=date)
                logger.info(
                    f"новые артикулы которых нет в таблице accurate_npd_purchase_calculation: {psql_new_nm_ids}, {date}")
                "Добавляем данные в бд psql"
                if psql_new_nm_ids:  # добавляем новые артикулы в бд psql
                    # если новых артикулов нет в таблице net_profit, то будут добавлены
                    await accurate_net_profit_pc_table.add_new_article_net_profit_data(time=net_profit_time,
                                                                                       data=psql_data,
                                                                                       nm_ids_net_profit=nm_ids_table_data,
                                                                                       new_nm_ids=psql_new_nm_ids)
                    logger.info("артикулы в бд таблицы accurate_npd_purchase_calculation актуализированы")

                # актуализируем информацию по полученному с таблицы чп по артикулам
                await accurate_net_profit_pc_table.update_net_profit_data(time=net_profit_time,
                                                                          response_data=psql_data,
                                                                          nm_ids_table_data=nm_ids_table_data,
                                                                          date=date)
            logger.info("актуализированы данные в бд таблицы accurate_npd_purchase_calculation")
        except KeyError as e:
            logger.warning(f"add_data_in_db_psql_purchase_calculation, KeyError {e}")

    async def update_purchase_calculation_data(self):
        gs_pc_service = PCGoogleSheet(creds_json=Setting().CREEDS_FILE_NAME, sheet=Setting().ORDERS_SHEET,
                                      spreadsheet=Setting().SPREADSHEET)

        date_object = datetime.datetime.today() - datetime.timedelta(days=1)
        yesterday = date_object.strftime("%d-%m-%Y")
        logger.info(f"yesterday : {yesterday}")
        if gs_pc_service.check_last_day_header_from_table(yesterday):
            gs_pc_service.shift_revenue_by_orders_headers(day=yesterday)
            logger.info(f"Добавлен новый заголовок: {yesterday}")
        logger.info("Актуализируем данные по заказам из бд в лист Расчет от заказов")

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

        await gs_pc_service.update_revenue_rows(edit_result,batch_update=True)
        logger.info("Данные добавлены в таблицу")
