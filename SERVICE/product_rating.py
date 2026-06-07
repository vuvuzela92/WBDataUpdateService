import asyncio
import json
from typing import Any

import aiohttp

from DATABASE.postgresql.repositories.article import ArticleTable
from DATABASE.postgresql.repositories.card_data import CardData
from logger import app_logger as logger
from settings import settings


class UpdateRating:
    MAX_CONCURRENT_REQUESTS = 50
    REQUEST_RETRIES = 3
    RETRY_DELAY_SECONDS = 2

    async def _fetch_rating(
            self,
            session: aiohttp.ClientSession,
            semaphore: asyncio.Semaphore,
            nm_id: int,
    ) -> tuple[int, float] | None:
        url = f"{settings.RATING_URL}{nm_id}"

        for attempt in range(1, self.REQUEST_RETRIES + 1):
            try:
                async with semaphore:
                    async with session.get(url) as response:
                        response.raise_for_status()
                        data = json.loads(await response.text())
                        rating = data['products'][0]['reviewRating']
                        return nm_id, rating
            except aiohttp.ClientResponseError as ex:
                logger.warning(
                    f"Не удалось получить рейтинг для {nm_id}: "
                    f"HTTP {ex.status}, попытка {attempt}/{self.REQUEST_RETRIES}"
                )
                if ex.status < 500 and ex.status != 429:
                    return None
            except (aiohttp.ClientError, asyncio.TimeoutError, json.JSONDecodeError, KeyError, IndexError) as ex:
                logger.warning(
                    f"Не удалось получить рейтинг для {nm_id}, "
                    f"попытка {attempt}/{self.REQUEST_RETRIES}: {type(ex).__name__}: {ex!r}"
                )

            if attempt < self.REQUEST_RETRIES:
                await asyncio.sleep(self.RETRY_DELAY_SECONDS * attempt)

        return None

    async def _process_batch(self, session: aiohttp.ClientSession, batch: list[int]) -> list[tuple[int, float]]:
        semaphore = asyncio.Semaphore(self.MAX_CONCURRENT_REQUESTS)
        tasks = [self._fetch_rating(session, semaphore, nm_id) for nm_id in batch]
        results = await asyncio.gather(*tasks)
        return [r for r in results if r is not None]

    async def main(self, connection: Any) -> None:
        logger.info('Получение артикулов из БД')
        rows = await ArticleTable(connection).get_articles()
        nm_ids = [row['nm_id'] for row in rows]
        logger.info(f'Получено {len(nm_ids)} артикулов, запрос рейтингов с card.wb.ru')

        all_results: list[tuple[int, float]] = []
        batches = [nm_ids[i:i + settings.RATING_BATCH_SIZE] for i in range(0, len(nm_ids), settings.RATING_BATCH_SIZE)]

        timeout = aiohttp.ClientTimeout(total=30, connect=10, sock_read=20)
        connector = aiohttp.TCPConnector(limit=self.MAX_CONCURRENT_REQUESTS)
        async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
            for index, batch in enumerate(batches, start=1):
                logger.info(f'Батч {index}/{len(batches)} ({len(batch)} артикулов)')
                results = await self._process_batch(session, batch)
                all_results.extend(results)

        failed_count = len(nm_ids) - len(all_results)
        if failed_count:
            logger.warning(f'Не удалось получить рейтинги для {failed_count} из {len(nm_ids)} артикулов')

        logger.info(f'Получено рейтингов: {len(all_results)}, обновление card_data')
        await CardData(db=connection).update_rating(data=all_results)
