import asyncio
from typing import Optional

import aiohttp

from settings import settings
from logger import app_logger as logger


class FinReportService:
    async def _make_request(
        self,
        url: str,
        method: str = "GET",
        max_retry: int = 3,
        retry_delay: int = 60,
        timeout: int = 120,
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

    async def fetch_daily_fin_reports(self) -> bool:
        return await self._make_request(
            url="fetch_daily_financial_reports",
            method="POST",
            retry_delay=600
        )

    async def update_daily_fin_reports_agg(self) -> bool:
        return await self._make_request(
            url="update_daily_fin_reports_agg",
            method="POST",
            retry_delay=30
        )
