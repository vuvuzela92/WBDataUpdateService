import asyncio
from pprint import pprint

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
import datetime
import pytz

from DATABASE.database import Database
from googlesheet import update_columns_in_purchase_calculation, PCGoogleSheet
from service import Service, SalesService, OrdersRevenuesService
from settings import Setting
from utils import net_profit_calculation

# Создаем экземпляр асинхронного планировщика
scheduler = AsyncIOScheduler()


# Асинхронная задача, которая запускается каждые 3 минуты
# @scheduler.scheduled_job('interval', seconds=1)
# async def async_job_every_3_minutes():
#     print(f"Асинхронная задача каждые 1 секунду: {datetime.now()}")
#
#
# # Асинхронная задача, которая запускается каждые 5 минут
@scheduler.scheduled_job('interval', minutes=1)
async def async_job_every_5_minutes():
    print(f"Асинхронная задача каждые 2 секунды: {datetime.datetime.now()}")
    # todo получение выручки с воронки
    # todo получение чп с таблиц "расчет от закупа" и "MAIN"
    # todo конкатенация данных
    # todo актуализация данных в бд
    # todo


# Асинхронная задача, которая запускается каждый день в 9 утра по московскому времени
@scheduler.scheduled_job(CronTrigger(hour=8, minute=30, second=10, timezone=pytz.timezone('Europe/Moscow')))
async def add_data_from_table_by_buyouts():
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


@scheduler.scheduled_job(CronTrigger(hour=8, minute=20, second=10, timezone=pytz.timezone('Europe/Moscow')))
async def add_data_from_table_by_orders_and_net_profit():
    orders = Service()
    await orders.update_orders_revenue_data_all_account()
    orders_revenues = OrdersRevenuesService()
    await orders_revenues.update_purchase_calculation_data()


# Запуск асинхронного планировщика
async def run_scheduler():
    scheduler.start()
    try:
        await asyncio.Event().wait()
    except (KeyboardInterrupt, SystemExit):
        pass


if __name__ == "__main__":
    print("Запуск приложения 🦍")
    asyncio.run(run_scheduler())
