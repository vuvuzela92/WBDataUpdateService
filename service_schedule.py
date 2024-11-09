import asyncio
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from datetime import datetime
import pytz
from service import Service, SalesService

# Создаем экземпляр асинхронного планировщика
scheduler = AsyncIOScheduler()


# Асинхронная задача, которая запускается каждые 3 минуты
@scheduler.scheduled_job('interval', seconds=1)
async def async_job_every_3_minutes():
    print(f"Асинхронная задача каждые 1 секунду: {datetime.now()}")


# Асинхронная задача, которая запускается каждые 5 минут
@scheduler.scheduled_job('interval', seconds=2)
async def async_job_every_5_minutes():
    print(f"Асинхронная задача каждые 2 секунды: {datetime.now()}")


# Асинхронная задача, которая запускается каждый день в 9 утра по московскому времени
@scheduler.scheduled_job(CronTrigger(hour=14, minute=14, second=10, timezone=pytz.timezone('Europe/Moscow')))
async def async_job_at_9_am():
    sales_service = SalesService()



    # todo перенос данных с main  продажи
    # todo актуализация данных в бд с апи вб по sales

    # todo получаем данные с таблицы по себесу налогу и проценту по условиям
    # todo сводим данные с бд получаем значение ЧП определяем по дням
    # todo update rows


# Запуск асинхронного планировщика
async def run_scheduler():
    scheduler.start()
    try:
        await asyncio.Event().wait()
    except (KeyboardInterrupt, SystemExit):
        pass


# Запуск приложения
asyncio.run(run_scheduler())
