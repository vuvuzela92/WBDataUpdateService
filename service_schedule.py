import html
import pytz
import asyncio
import datetime

from apscheduler.events import EVENT_JOB_ERROR
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger
from apscheduler.schedulers.asyncio import AsyncIOScheduler

from SERVICE.banned_products import BannedProductsService
from SERVICE.goods_return import GoodsReturn
from SERVICE.supplier_incomes import SupplierIncomesService
from SERVICE.wb_feedbacks import WBFeedbacksService
from service import Service
from notification import telegram
from SERVICE.sales import SalesService
from DATABASE.database import Database
from SERVICE.product_rating import UpdateRating
from SERVICE.unshipping_goods import UnshippingGoods
from SERVICE.assembly_task import AssemblyTaskService
from SERVICE.orders_revenues import OrdersRevenuesService
from SERVICE.net_profit_from_sales import NetProfitFromSalesService
from googlesheet import update_columns_in_purchase_calculation, PCGoogleSheet
from SERVICE.accurate_npd_purchase_calculation import AccurateNetProfitPurchaseCalculationService
from SERVICE.fin_reports import FinReportService
from SERVICE.article import ArticleService
from SERVICE.procurement_products import ProcurementProductsSheetService
from SERVICE.product_wb_health_analitics import ProductWBHealthAnalyticsService
from SERVICE.wb_cards_data_sync import WBCardsDataSyncService
from SERVICE.wb_cards_groups import WBCardsGroupsManager
from response import HttpClient, AsyncHttpClient

from settings import Setting
from utils import net_profit_calculation
from logger import log_job, app_logger as logger

# Создаем экземпляр асинхронного планировщика
scheduler = AsyncIOScheduler(job_defaults={'misfire_grace_time': 1000, 'max_instances': 1})



async def actualize_marketplace_incomes_data():
    service = SupplierIncomesService()
    await service.get_supplier_incomes_data()

@scheduler.scheduled_job(IntervalTrigger(minutes=30), coalesce=True)
async def add_data_about_hanging_assembly_task():
    service = Service()
    await service.get_and_add_in_gc()

@scheduler.scheduled_job(IntervalTrigger(minutes=30), coalesce=True)
async def actualize_goods_returns_in_db():
    service = GoodsReturn()
    await service.actualize_goods_returns_in_db()

@scheduler.scheduled_job(CronTrigger(hour="*", minute=33, timezone=pytz.timezone('Europe/Moscow')), coalesce=True)
async def actualize_data_by_real_stocks_qty():
    """Актуализация информации по 'фактическим' остаткам. Зависим от метода actualize_assembly_tasks_by_wild_from_table """
    service = Service()
    await service.actualize_data_by_real_stocks_qty()


@scheduler.scheduled_job(IntervalTrigger(minutes=5), coalesce=True)
@log_job
async def actualize_actually_data_by_qty():
    """Актуализация в бд данных по ценам и скидкам"""
    logger.info("Актуализация в бд данных по состоянию остатков")
    service = Service()
    await service.add_in_db_actually_data_by_qty()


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
    await WBCardsDataSyncService.execute()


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
    unit_data = {str(k): v for k, v in result_to_update['unit_data'].items()}
    gs_service_main.insert_wild_data_correct(data_dict=unit_data,sheet_header = "артикул")
    logger.info("Актуализируем данные по заказам в листе Количество заказов")
    gs_service_orders = PCGoogleSheet(
        spreadsheet=Setting().UNIT_SPREADSHEET,
        sheet=Setting().UNIT_ORDERS_COUNT_SHEET,
        creds_json=Setting().CREEDS_FILE_NAME
    )
    orders_data = {str(k): v for k, v in result_to_update['orders_data'].items()}
    gs_service_orders.insert_wild_data_correct(data_dict=orders_data,sheet_header = "артикул")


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
    assembly_task = AssemblyTaskService()
    await assembly_task.add_assembly_tasks_by_wild_from_table()


@scheduler.scheduled_job(CronTrigger(hour="*", minute=45, timezone=pytz.timezone('Europe/Moscow')), coalesce=True)
@log_job
async def actualize_supply_data_in_db():
    logger.info(f"Добавление сборочных заданий по шаблону")
    assembly_task = AssemblyTaskService()
    await assembly_task.actualize_supply_data_in_db()



@scheduler.scheduled_job(CronTrigger(hour="*", minute=1, timezone=pytz.timezone('Europe/Moscow')), coalesce=True)
@log_job
async def actualize_group_data_by_assembly_task():
    logger.info(f"Актуализация групповых итоговых данных по сборочным заданиям ")
    try:
        assembly_task_service = AssemblyTaskService()
        await assembly_task_service.sum_assembly_task_status()
        logger.info(f"Актуализация групповых итоговых данных по сборочным заданиям завершена")
    except Exception as e:
        logger.error(f"Ошибка в актуализации групповых итоговых данных по сборочным заданиям: {e}")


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


@scheduler.scheduled_job(CronTrigger(hour=7, minute=20, second=10, timezone=pytz.timezone('Europe/Moscow')), coalesce=True)
@log_job
async def add_data_from_table_by_buyouts():
    sales_service = SalesService()
    net_profit_from_sales = NetProfitFromSalesService()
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
        logger.info(f"Добавлен новый заголовок: {yesterday_header_format_dm}")

    if gs_service.check_last_day_header_from_table(yesterday_format_from_header_dmy):
        gs_service.shift_revenue_columns_to_the_left(last_day=yesterday_format_from_header_dmy)
        logger.info(f"Добавлен новый заголовок: {yesterday_format_from_header_dmy}")

    try:
        await gs_service.clean_rows_save_formulas()
        logger.info("Ячейки в листе Продажи очищены")
    except Exception as e:
        logger.error(f"Попытка очистки ячеек в листе Продажи. Неотслеживаемая ошибка: {e}")

    logger.info("Актуализируем данные по артикулам из листа MAIN в лист ПРОДАЖИ")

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

        # сводим данные с бд получаем значение ЧП определяем по дням
        result_data = await net_profit_calculation(db_data=database_data, sheet_data=sheet_data)
        await net_profit_from_sales.add_net_profit_sales_data_in_db(db=connection, data=result_data)

        # получаем данные с таблицы net_profit_from_sales за последние 30 дней
        result = await net_profit_from_sales.get_net_profit_from_sales_data_by_db_latest_days(db=connection)

    await gs_service.update_revenue_rows(result,batch_update=True)


@scheduler.scheduled_job(IntervalTrigger(minutes=30), coalesce=True)
@log_job
async def update_reshipment_status_assembly_tasks():
    logger.info(f"Обновлению статуса повторной отгрузки сборочных товаров")
    current_datetime = datetime.datetime.today()
    await UnshippingGoods().get_status_unshipping_goods()
    end_time = datetime.datetime.today() - current_datetime
    logger.info(f"Актуализация рейтинга товаров завершена. Время выполнения:{end_time}")


@scheduler.scheduled_job(CronTrigger(hour=7, minute=30, second=10, timezone=pytz.timezone('Europe/Moscow')), coalesce=True)
@scheduler.scheduled_job(CronTrigger(hour=13, minute=5, second=11, timezone=pytz.timezone('Europe/Moscow')), coalesce=True)
@log_job
async def fetch_daily_fin_reports():
    logger.info(f"Обновление данных по финансовым отчетам")
    current_datetime = datetime.datetime.today()
    report_service = FinReportService()

    try:
        # обновляем данные за последние три дня на случай ошибок за предыдущие дни
        await report_service.update_all_fin_reports(number_of_last_days=3)
    except Exception as e:
        logger.error(f"Необработанное исключение: {e}")

    end_time = datetime.datetime.today() - current_datetime
    logger.info(f"Обновление данных по финансовым отчетам завершено. Время выполнения:{end_time}")


@scheduler.scheduled_job(IntervalTrigger(hours=1), coalesce=True)
@log_job
async def update_blocked_products():
    """Корутина обновления отчистки таблицы и заполнения по заблокированным товарам"""
    logger.info(f"Обновление данных по заблокированным товарам")
    current_datetime = datetime.datetime.today()

    await BannedProductsService.update_banned_products()

    end_time = datetime.datetime.today() - current_datetime
    logger.info(f"Обновление данных по заблокированным товарам завершено. Время выполнения:{end_time}")


def job_error_listener(event):
    job = scheduler.get_job(event.job_id)
    if job:
        job_name = job.name if getattr(job, "name", None) else job.func.__name__
    else:
        job_name = event.job_id

    error_message = (
        f"WBDataUpdateService: <b><u>{html.escape(str(job_name.upper()))}</u></b>  "
        f"{datetime.datetime.now().strftime('%Y-%m-%d at %H:%M:%S')}  ERROR  "
        f"{html.escape(str(job_name))} - Exception: {html.escape(str(event.exception))}\n"
        f"Traceback:<blockquote expandable>{html.escape(str(event.traceback))}</blockquote>"
    )
    asyncio.create_task(telegram(error_message))


@scheduler.scheduled_job(CronTrigger(hour=3, minute=30, second=10, timezone=pytz.timezone('Europe/Moscow')), coalesce=True)
@scheduler.scheduled_job(CronTrigger(hour=13, minute=30, second=11, timezone=pytz.timezone('Europe/Moscow')), coalesce=True)
@log_job
async def update_wb_articles():
    logger.info(f"Обновление данных карточек ВБ в БД и гугл-таблице...")
    current_datetime = datetime.datetime.today()
    article_service = ArticleService()

    try:
        await article_service.execute_update_articles()
    except Exception as e:
        logger.error(f"Необработанное исключение: {e}")

    end_time = datetime.datetime.today() - current_datetime
    logger.info(f"Обновление данных карточек ВБ в БД и гугл-таблице завершено. Время выполнения:{end_time}")


@scheduler.scheduled_job(IntervalTrigger(minutes=5), coalesce=True)
@log_job
async def update_product_wb_health_analitics():
    logger.info(f"Обновление статистики по карточкам товаров по аккаунтам...")
    current_datetime = datetime.datetime.today()

    try:
        await ProductWBHealthAnalyticsService.refresh()
    except Exception as e:
        logger.error(f"Необработанное исключение: {e}")

    end_time = datetime.datetime.today() - current_datetime
    logger.info(f"Обновление статистики по карточкам товаров по аккаунтам завершено. Время выполнения:{end_time}")

# @scheduler.scheduled_job(
#     CronTrigger(hour=8, minute=45, second=0, timezone=pytz.timezone('Europe/Moscow')),
#     coalesce=True) #пока не станет ясно кто затирает данные после
@scheduler.scheduled_job(IntervalTrigger(hours=1), coalesce=True)
@log_job
async def actualize_reviews_count_job():
    """актуализирует количество отзывов WB в Google Sheet UNIT 2.0"""
    logger.info("Старт актуализации количества отзывов WB в Google Sheet")

    service = WBFeedbacksService()
    reviews_data = await service.get_reviews_count_data_for_unit_sheet()

    if not reviews_data:
        logger.info("Нет данных по отзывам для обновления Google Sheet")
        return

    gs_service_main = PCGoogleSheet(
        spreadsheet=Setting().UNIT_SPREADSHEET,
        sheet=Setting().UNIT_SHEET,
        creds_json=Setting().CREEDS_FILE_NAME
    )
    gs_service_main.insert_wild_data_correct( data_dict=reviews_data, sheet_header="артикул")
    

@scheduler.scheduled_job(IntervalTrigger(hours=2), coalesce=True)
@log_job
async def join_wb_cards_by_product_groups():
    logger.info(f"Объединение карточек по аккаунтам...")
    current_datetime = datetime.datetime.today()

    try:
        await WBCardsGroupsManager.execute()
    except Exception as e:
        logger.error(f"Необработанное исключение: {e}")

    end_time = datetime.datetime.today() - current_datetime
    logger.info(f"Объединение карточек товаров по аккаунтам завершено. Время выполнения:{end_time}")


@scheduler.scheduled_job(
    CronTrigger(
        hour="8-20",
        minute=0,
        second=0,
        timezone=pytz.timezone('Europe/Moscow'),
    ),
    coalesce=True,
)
@log_job
async def update_procurement_products_storage():
    """
    Обновляет данные товаров закупщиков из Google Sheet в stickers_storage.
    """

    logger.info("Старт обновления данных товаров закупщиков в public.stickers_storage")
    current_datetime = datetime.datetime.today()

    service = ProcurementProductsSheetService()
    await service.save_products_from_google_sheet()

    end_time = datetime.datetime.today() - current_datetime
    logger.info(
        f"Обновление данных товаров закупщиков в public.stickers_storage завершено. "
        f"Время выполнения:{end_time}"
    )


async def run_scheduler():
    scheduler.add_listener(job_error_listener, EVENT_JOB_ERROR)
    scheduler.start()

    try:
        await asyncio.Event().wait()
    except (KeyboardInterrupt, SystemExit):
        pass


async def cleanup():
    """
    Очистка ресурсов при завершении.
    """
    logger.info("Завершение работы: закрываем соединения...")

    if scheduler.running:
        scheduler.shutdown(wait=True)
        logger.debug("Scheduler остановлен.")
    
    await Database.close()
    logger.debug(f"Пул подключений к базе данных закрыт.")

    await AsyncHttpClient.close_all_instances()
    logger.debug("AsyncHttpClient сессии закрыты.")
    
    HttpClient.close_all_instances()
    logger.debug("HttpClient сессии закрыты.")
    
    logger.info("Все ресурсы освобождены.")


if __name__ == "__main__":
    start_time = datetime.datetime.today()
    logger.info(f"Запуск приложения 🦍🦒")

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    try:
        loop.run_until_complete(run_scheduler())
    finally:
        if not loop.is_closed():
            loop.run_until_complete(cleanup())
            loop.close()

    logger.info("Приложение завершено.")
