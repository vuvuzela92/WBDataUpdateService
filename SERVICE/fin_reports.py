import asyncio

import aiohttp

from settings import settings
from logger import app_logger as logger


class FinReportService:

    @classmethod
    async def fetch_daily_fin_reports(cls) -> bool:
        url = "http://{ip}:{port}/api/fin_reports/jobs/fetch_daily_financial_reports".format(
            ip=settings.STARVECTOR_APP_IP_ADDRESS,
            port=settings.STARVECTOR_APP_PORT,
        )
        headers = {
            "X-API-Key": settings.SCHEDULER_API_KEY,
            "Content-Type": "application/json"
        }

        MAX_RETRIES = 3
        RETRY_DELAY = 600
        TIMEOUT = aiohttp.ClientTimeout(total=120)

        for attempt in range(1, MAX_RETRIES + 1):
            try:
                async with aiohttp.ClientSession(timeout=TIMEOUT) as session:
                    async with session.post(url, headers=headers) as response:
                        response_text: str = await response.text()

                        logger.info(f"HTTP {response.status}: {response_text or "Empty response"}")

                        if 200 <= response.status < 300:
                            logger.info(f"Success (HTTP {response.status})")
                            return True

                        should_retry = (
                            response.status == 408 or
                            response.status == 429 or
                            500 <= response.status < 600
                        )

                        if should_retry:
                            logger.warning(f"Попытка {attempt}: failed (HTTP {response.status})")

                            if attempt < MAX_RETRIES:
                                logger.info(f"Повторный запрос через {RETRY_DELAY} секунд...")

                                await asyncio.sleep(RETRY_DELAY)
                            else:
                                logger.error("Все попытки провалились")
                        else:
                            logger.error(f"Non-retryable status {response.status}")
                            return False

            except asyncio.TimeoutError:
                logger.warning(f"Попытка {attempt}: failed (HTTP 408 due to timeout)")

                if attempt < MAX_RETRIES:
                    logger.info(f"Повторный запрос через {RETRY_DELAY} секунд...")

                    await asyncio.sleep(RETRY_DELAY)
                else:
                    logger.error("Все попытки провалились")
                    return False

            except Exception as e:
                logger.error(f"Необработанное исключение. Попытка {attempt}: {e}")
                return False

        return False
