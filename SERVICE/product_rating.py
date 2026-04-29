import asyncio
import json
from pprint import pprint
from typing import Any

import aiohttp

from DATABASE.postgresql.repositories.article import ArticleTable
from DATABASE.postgresql.repositories.card_data import CardData
from logger import app_logger as logger
from settings import settings


class UpdateRating:

    async def _fetch_rating(self, session: aiohttp.ClientSession, nm_id: int) -> tuple[int, float] | None:
        url = f"{settings.RATING_URL}{nm_id}"
        try:
            async with session.get(url) as response:
                response.raise_for_status()
                data = json.loads(await response.text())
                # pprint(data)
                rating = data['products'][0]['reviewRating']
                return nm_id, rating
        except (aiohttp.ClientResponseError, KeyError, IndexError) as ex:
            logger.warning(f"Не удалось получить рейтинг для {nm_id}: {ex}")
            return None

    async def _process_batch(self, session: aiohttp.ClientSession, batch: list[int]) -> list[tuple[int, float]]:
        tasks = [self._fetch_rating(session, nm_id) for nm_id in batch]
        results = await asyncio.gather(*tasks)
        return [r for r in results if r is not None]

    async def main(self, connection: Any) -> None:
        logger.info('Получение артикулов из БД')
        rows = await ArticleTable(connection).get_articles()
        nm_ids = [row['nm_id'] for row in rows]
        logger.info(f'Получено {len(nm_ids)} артикулов, запрос рейтингов с card.wb.ru')

        all_results: list[tuple[int, float]] = []
        batches = [nm_ids[i:i + settings.RATING_BATCH_SIZE] for i in range(0, len(nm_ids), settings.RATING_BATCH_SIZE)]

        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=120)) as session:
            for index, batch in enumerate(batches, start=1):
                logger.info(f'Батч {index}/{len(batches)} ({len(batch)} артикулов)')
                results = await self._process_batch(session, batch)
                all_results.extend(results)

        logger.info(f'Получено рейтингов: {len(all_results)}, обновление card_data')
        await CardData(db=connection).update_rating(data=all_results)
