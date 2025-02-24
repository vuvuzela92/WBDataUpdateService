import json
from typing import List, Dict, Any
import aiohttp
import asyncio
import aiofiles
import loguru
from settings import settings

logger = loguru.logger


def check_articles(article: str) -> bool:
    return article.isdigit()


async def get_articles() -> List[str]:
    logger.info('Получение артикулов')
    articles = []
    async with aiofiles.open('/Users/uventus/Downloads/фул артикулы', 'r') as f:
        async for line in f:
            article = line.strip()
            if check_articles(article):
                articles.append(article)
            else:
                logger.info('Не корректный артикул')
    return articles


async def url_get_response(session: aiohttp.ClientSession, article: str) -> str | None:
    try:
        async with session.get(f"{settings.URL_RATING}{article}") as response:
            response.raise_for_status()
            return await response.text()
    except aiohttp.ClientResponseError as ex:
        logger.warning(f"Ошибка при получении {article}: {ex}")
        return None


async def get_rating_data(response: dict) -> float | None:
    try:
        return response['data']['products'][0]['reviewRating']
    except (KeyError, IndexError):
        logger.info('Нет данных о рейтинге, отсутствует ключ products или reviewRating')
        return None
    except Exception as ex:
        logger.error(f"Ошибка обработки данных: {ex}")
        return None


async def process_batch(articles: List[str]) -> List[Dict[str, float]]:
    logger.info(f'Обработка батча из {len(articles)} артикулов')
    results = []
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=120)) as session:
        tasks = [url_get_response(session, article) for article in articles]
        responses = await asyncio.gather(*tasks)

        for article, response in zip(articles, responses):
            if response:
                rating = await get_rating_data(json.loads(response))
                if rating is not None:
                    results.append({article: rating})
    return results


async def get_ratings(articles: List[str]) -> List[Dict[str, float]]:
    logger.info(f'Начало обработки {len(articles)} артикулов')
    batches = [articles[i:i + settings.BATCH_SIZE] for i in range(0, len(articles), settings.BATCH_SIZE)]
    all_results = []
    for index, batch in enumerate(batches):
        logger.info(f'Обработка батча {index + 1} из {len(batches)}')
        results = await process_batch(batch)
        all_results.extend(results)
    logger.info(f'Обработка завершена, всего получено {len(all_results)} рейтингов')
    return all_results


async def save_to_db(result: List[Dict[str, float]]):
    logger.info(f'Сохранение {len(result)} записей в базу данных')
    # print(result)
    # TODO: Реализация сохранения в БД или google таблицу
    pass


async def main():
    logger.info('Запуск программы получения рейтинга')
    articles = await get_articles()
    result = await get_ratings(articles)
    await save_to_db(result)


if __name__ == '__main__':
    asyncio.run(main())
