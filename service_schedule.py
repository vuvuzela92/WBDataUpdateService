import asyncio
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger
import datetime
import pytz

from DATABASE.database import Database
from googlesheet import update_columns_in_purchase_calculation, PCGoogleSheet
from SERVICE.assembly_task import AssemblyTaskService
from SERVICE.sales import SalesService
from SERVICE.orders_revenues import OrdersRevenuesService
from SERVICE.accurate_npd_purchase_calculation import AccurateNetProfitPurchaseCalculationService
from SERVICE.net_profit_from_sales import NetProfitFromSalesService
from SERVICE.product_rating import UpdateRating
from service import Service

from settings import Setting
from utils import net_profit_calculation

from logger import log_job, app_logger as logger

# Создаем экземпляр асинхронного планировщика
# scheduler = AsyncIOScheduler()
scheduler = AsyncIOScheduler(job_defaults={'misfire_grace_time': 1000, 'max_instances': 1})


@scheduler.scheduled_job(IntervalTrigger(minutes=20), coalesce=True)
@log_job
async def actualize_price_discount_data():
    """Актуализация в бд данных по ценам и скидкам"""
    logger.info("Актуализация в бд данных по ценам и скидкам")
    service = Service()
    await service.update_price_discount_data()


@scheduler.scheduled_job(IntervalTrigger(minutes=5), coalesce=True)
@log_job
async def actualize_net_profit_orders_revenue_current_day():
    """Актуализация в бд данных по чистой прибыли и воронке продаж"""
    logger.info("Актуализация в бд данных по чистой прибыли и воронке продаж")
    service = Service()
    print("Актуализация выручки и чистой прибыли (из unit gs) в бд")
    await service.actualize_net_profit_and_orders_revenues_data()


@scheduler.scheduled_job(IntervalTrigger(minutes=6), coalesce=True)
@log_job
async def actualize_all_card_data_in_db():
    """Задача обновления состояния данных карточек по всем кабинетам"""
    logger.info("Задача обновления состояния данных карточек по всем кабинетам")
    service = Service()
    await service.actualize_card_data_in_db()


@scheduler.scheduled_job(CronTrigger(hour=8, minute=30, second=59, timezone=pytz.timezone('Europe/Moscow')), coalesce=True)
@log_job
async def actualize_gsheet_data_by_anp_and_orders_revenues():
    """Актуализация данных по выручке и количестве заказов в бд таблицах (accurate_net_profit_data, orders_revenues)
     и чп в гугл листе"""
    days_ago = 1  # данные за сколько дней назад (1 - вчера)Запрещено для этого метода указывать текущий день
    service = Service()
    # Актуализируем данные в бд по заказам и выручке в таблицах с чп и воронке продаж.
    # Собираем данные для актуализации их в гугл таблицах
    result_to_update = await service.recalculations_actualize_net_profit_data_and_revenues_orders(days_ago=days_ago)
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




@scheduler.scheduled_job(CronTrigger(hour=7, minute=1, second=59, timezone=pytz.timezone('Europe/Moscow')), coalesce=True)
@log_job
async def add_data_from_table_by_orders_and_net_profit():
    orders = OrdersRevenuesService()
    anp_purchase_calculation = AccurateNetProfitPurchaseCalculationService()
    logger.info("Актуализируем данные по артикулам из листа MAIN в лист Расчет от заказов")
    update_columns_in_purchase_calculation(worksheet_name=Setting().ORDERS_SHEET)
    await orders.update_orders_revenue_data_all_account()
    await anp_purchase_calculation.update_purchase_calculation_data()


@scheduler.scheduled_job(IntervalTrigger(hours=1), coalesce=True)
@log_job
async def actually_cost_price_in_db():
    current_datetime = datetime.datetime.today()
    logger.info(f"Актуализация данных по закупочной стоимости в БД")
    service = Service()
    await service.get_and_add_sopost_data()
    end_time = datetime.datetime.today() - current_datetime
    logger.info(
        f"Актуализация зак. ст. завершена. Данные в бд таблицы cost_price обновлено. Время выполнения:{end_time}")


@scheduler.scheduled_job(CronTrigger(hour="*", minute=31, timezone=pytz.timezone('Europe/Moscow')), coalesce=True)
@log_job
async def actualize_assembly_tasks_by_wild_from_table():
    logger.info(f"Добавление сборочных заданий по шаблону")
    assembly__task = AssemblyTaskService()
    await assembly__task.add_assembly_tasks_by_wild_from_table()


@scheduler.scheduled_job(CronTrigger(hour="*", minute=1, timezone=pytz.timezone('Europe/Moscow')), coalesce=True)
@log_job
async def actualize_group_data_by_assembly_task():
    logger.info(f"Актуализация групповых итоговых данных по сборочным заданиям ")
    try:
        assembly_task_service = AssemblyTaskService()
        await assembly_task_service.sum_assembly_task_status()
        logger.info(f"Актуализация групповых итоговых данных по сборочным заданиям завершена")
    except Exception as e:
        logger.exception(f"Ошибка в актуализации групповых итоговых данных по сборочным заданиям: {e}")


@scheduler.scheduled_job(IntervalTrigger(minutes=30), coalesce=True)
@log_job
async def actualize_product_rating_articles():
    current_datetime = datetime.datetime.today()
    logger.info(f"Актуализация данных по рейтингу товаров в БД")
    update_rating: UpdateRating = UpdateRating()
    async with Database() as connection:
        await update_rating.main(connection)
    end_time = datetime.datetime.today() - current_datetime
    logger.info(f"Актуализация рейтинга товаров завершена. Время выполнения:{end_time}")


# Запуск асинхронного планировщика
async def run_scheduler():
    scheduler.start()
    try:
        await asyncio.Event().wait()
    except (KeyboardInterrupt, SystemExit):
        pass


if __name__ == "__main__":
    start_time = datetime.datetime.today()
    logger.info(f"Запуск приложения 🦍")
    asyncio.run(run_scheduler())
