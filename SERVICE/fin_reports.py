import asyncio
from datetime import datetime, timedelta
from typing import Optional

import aiohttp

from DATABASE.database import Database
from DATABASE.postgresql.repositories.fin_report import FinReportRepository
from settings import settings
from logger import app_logger as logger


class FinReportService:
    async def _make_request(
        self,
        url: str,
        method: str = "GET",
        max_retry: int = 3,
        retry_delay: int = 60,
        timeout: int = 180,
        data: Optional[dict] = None
    ) -> bool:
        full_url = "http://{ip}:{port}/api/fin_reports/jobs/{url}".format(
            ip=settings.STARVECTOR_APP_IP_ADDRESS,
            port=settings.STARVECTOR_APP_PORT,
            url=url,
        )
        headers = {
            "X-API-Key": settings.SCHEDULER_API_KEY,
            "Content-Type": "application/json"
        }

        MAX_RETRIES = max_retry
        RETRY_DELAY = retry_delay
        TIMEOUT = aiohttp.ClientTimeout(total=timeout)

        for attempt in range(1, MAX_RETRIES + 1):
            try:
                async with aiohttp.ClientSession(timeout=TIMEOUT) as session:
                    async with session.request(
                        url=full_url, 
                        method=method,
                        headers=headers,
                        json=data,
                    ) as response:
                        response_text: str = await response.text()

                        logger.info(f"HTTP {response.status}: {response_text or "Empty response"}")

                        if 200 <= response.status < 300:
                            logger.info(f"Success (HTTP {response.status}, URL {full_url})")
                            return True

                        should_retry = (
                            response.status == 408 or
                            response.status == 429 or
                            500 <= response.status < 600
                        )

                        if should_retry:
                            logger.warning(f"Попытка {attempt}: failed (HTTP {response.status}, URL {full_url}))")

                            if attempt < MAX_RETRIES:
                                logger.info(f"Повторный запрос через {RETRY_DELAY} секунд...")

                                await asyncio.sleep(RETRY_DELAY)
                            else:
                                logger.error("Все попытки провалились")
                        else:
                            logger.error(f"Non-retryable status {response.status}, URL {full_url})")
                            return False
            except asyncio.TimeoutError:
                logger.warning(f"Попытка {attempt}: failed (HTTP 408 due to timeout, URL {full_url}))")

                if attempt < MAX_RETRIES:
                    logger.info(f"Повторный запрос через {RETRY_DELAY} секунд...")

                    await asyncio.sleep(RETRY_DELAY)
                else:
                    logger.error(f"Все попытки провалились, URL {full_url})")
                    return False

            except Exception as e:
                logger.error(f"Необработанное исключение. Попытка {attempt}: {e}, URL {full_url})")
                return False

        return False

    async def update_all_fin_reports(self, number_of_last_days: int = 1):
        logger.info("Обновление ежедневных финансовых отчетов.")
        fetched_dayly_reports = await self.fetch_daily_fin_reports(number_of_last_days)

        if not fetched_dayly_reports:
            logger.error("Обновление ежедневных финансовых отчетов завершено с ошибкой.")
        
        number_of_last_weeks = (number_of_last_days // 7) + 1
        fetched_weekly_reports = await self.fetch_weekly_fin_reports(number_of_last_weeks)

        if not fetched_weekly_reports:
            logger.error("Обновление еженедельных финансовых отчетов завершено с ошибкой.")

        logger.info("Обновление таблицы штрафов.")
        await self.update_penalties_on_db()

        logger.info("Обновление таблицы с агрегированными данными по ежедневным отчетам.")
        updated_reports_agg = await self.update_daily_fin_reports_agg(number_of_last_days)

        if not updated_reports_agg:
            logger.error("Обновление ежедневных агрегированных отчетов завершено с ошибкой.")

        logger.info("Обновление таблицы с удержаниями по ежедневным отчетам.")
        updated_deductions = await self.update_daily_fin_reports_deduction(number_of_last_days)

        if not updated_deductions:
            logger.error("Обновление ежедневных отчетов об удержаниях завершено с ошибкой.")

        logger.info("Обновление таблицы 'Процент выкупа товаров по дням'.")
        await self.update_buyout_return_percent_on_db()

    async def fetch_daily_fin_reports(self, number_of_last_days: int = 1) -> bool:
        if number_of_last_days < 1:
            raise ValueError("number_of_last_days должен быть не меньше 1")

        yesterday = datetime.now().date() - timedelta(days=1)
        date_from = yesterday - timedelta(days=number_of_last_days - 1)

        date_from_str = date_from.strftime("%Y-%m-%d")
        date_to_str = yesterday.strftime("%Y-%m-%d")

        return await self._make_request(
            url=f"fetch_daily_financial_reports?date_from={date_from_str}&date_to={date_to_str}",
            method="POST",
            retry_delay=600,
            timeout=600,
        )

    async def fetch_weekly_fin_reports(self, number_of_last_weeks: int = 1) -> bool:
        if number_of_last_weeks < 1:
            raise ValueError("number_of_last_weeks должен быть не меньше 1")

        yesterday = datetime.now().date() - timedelta(days=1)
        today = datetime.today().date()
        last_sunday = today - timedelta(days=(today.weekday() + 1) % 7)
        date_from = last_sunday - timedelta(weeks=number_of_last_weeks - 1)

        date_from_str = date_from.strftime("%Y-%m-%d")
        date_to_str = yesterday.strftime("%Y-%m-%d")

        return await self._make_request(
            url=f"fetch_weekly_financial_reports?date_from={date_from_str}&date_to={date_to_str}",
            method="POST",
            retry_delay=600,
            timeout=600,
        )

    async def update_daily_fin_reports_agg(self, number_of_last_days: int = 1) -> bool:
        return await self._make_request(
            url=f"update_daily_fin_reports_agg?number_of_last_days={number_of_last_days}",
            method="POST",
            retry_delay=30
        )

    async def update_daily_fin_reports_deduction(self, number_of_last_days: int = 1) -> bool:
        return await self._make_request(
            url=f"update_daily_fin_reports_deductions?number_of_last_days={number_of_last_days}",
            method="POST",
            retry_delay=30
        )

    async def update_penalties_on_db(self):
        async with Database() as connection:
            repository = FinReportRepository(connection)
            await repository.update_penalties()

    async def update_buyout_return_percent_on_db(self):
        async with Database() as connection:
            repository = FinReportRepository(connection)
            await repository.update_buyout_return_percent()
