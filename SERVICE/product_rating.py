import json
from typing import List, Dict, Any
import aiohttp
import asyncio
from settings import settings
from DATABASE.postgresql.repositories.article import ArticleTable
from DATABASE.postgresql.repositories.card_data import CardData
from logger import get_logger

logger = get_logger()


class UpdateRating:

    @staticmethod
    async def get_articles_db(connection: Any) -> List[str]:
        """Получает артикулы из базы данных.
        Эта функция получает все артикулы из таблицы товаров в базе данных.=
        Args:
            connection: Подключение к базе данных.
        Returns:
            Список артикулов.
        """
        logger.info('Получение артикулов из БД')
        article_table: List[Dict[str, Any]] = await ArticleTable(connection).get_articles()
        return [article["nm_id"] for article in article_table]

    @staticmethod
    async def url_get_response(session: aiohttp.ClientSession, article: str) -> str | None:
        """Выполняет GET-запрос по-указанному URL и возвращает текст ответа.
        Эта функция использует предоставленную сессию для выполнения GET-запроса к указанному URL-адресу,
         обрабатывая потенциальные ошибки HTTP.
        Args:
            session: Объект aiohttp.ClientSession.
            article: Артикул для включения в URL.
        Returns:
            Текст ответа в виде строки, если запрос выполнен успешно, или None, если произошла ошибка.
        """
        try:
            async with session.get(f"{settings.RATING_URL}{article}") as response:
                response.raise_for_status()
                return await response.text()
        except aiohttp.ClientResponseError as ex:
            logger.warning(f"Ошибка при получении {article}: {ex}")
            return None

    @staticmethod
    async def get_rating_data(response: dict) -> float | None:
        """Извлекает рейтинг из словаря ответа.
        Эта функция пытается получить значение 'reviewRating' из вложенной структуры словаря.
        Args:
            response: Словарь, содержащий данные ответа.
        Returns:
            Рейтинг в виде числа с плавающей запятой или None, если рейтинг не найден или произошла ошибка.
        """
        try:
            return response['data']['products'][0]['reviewRating']
        except (KeyError, IndexError):
            logger.warning('Нет данных о рейтинге, отсутствует ключ products или reviewRating')
            return None
        except Exception as ex:
            logger.warning(f"Ошибка обработки данных: {ex}")
            return None

    async def process_batch(self, articles: List[str]) -> List[Dict[str, float]]:
        """Обрабатывает пакет артикулов для получения их рейтингов.
        Этот метод асинхронно получает рейтинги для нескольких артикулов, используя асинхронные запросы.
        Args:
            articles: Список артикулов для обработки.
        Returns:
            Список словарей, где каждый словарь содержит артикул и его рейтинг.
        """
        logger.info(f'Обработка батча из {len(articles)} артикулов')
        results = []
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=120)) as session:
            tasks = [self.url_get_response(session, article) for article in articles]
            responses = await asyncio.gather(*tasks)

            for article, response in zip(articles, responses):
                if response:
                    rating = await self.get_rating_data(json.loads(response))
                    if rating is not None:
                        results.append({article: rating})
        return results

    async def get_ratings(self, articles: List[str]) -> List[Dict[str, float]]:
        """Получает рейтинги для списка артикулов.
        Этот метод обрабатывает артикулы партиями и получает их рейтинги с помощью метода `process_batch`.
        Args:
            articles: Список артикулов.
        Returns:
            Список словарей, где каждый словарь содержит артикул и его рейтинг.
        """
        logger.info(f'Начало обработки {len(articles)} артикулов')
        batches = [articles[i:i + settings.RATING_BATCH_SIZE] for i in
                   range(0, len(articles), settings.RATING_BATCH_SIZE)]
        all_results = []
        for index, batch in enumerate(batches):
            logger.info(f'Обработка батча {index + 1} из {len(batches)}')
            results = await self.process_batch(batch)
            all_results.extend(results)
        logger.info(f'Обработка завершена, всего получено {len(all_results)} рейтингов')
        return all_results

    @staticmethod
    async def transform_data_to_update_revenue_rows(result: List[Dict[str, Any]]) -> Dict[int, Dict[str, float]]:
        """Преобразует данные рейтинга для обновления строк дохода.
        Эта функция преобразует список словарей в словарь,
         подходящий для обновления строк дохода, отфильтровывая нулевые значения рейтинга.
        Args:
            result: Список словарей, где каждый словарь содержит идентификатор товара (ключ) и его рейтинг (значение).
        Returns:
            Словарь, где ключи - идентификаторы товаров (целые числа), а значения - словари, содержащие рейтинг.
        """
        logger.info('Преобразование данных для записи в таблицу')
        data_dict: Dict[int, Dict[str, float]] = {
            int(key): {"Рейтинг": value} for d in result for key, value in d.items()
            if value != 0}
        return data_dict

    async def main(self, connection):
        """Запускает основной процесс обновления рейтингов.
        Этот метод получает список артикулов из базы данных,
        затем получает их рейтинги и обновляет данные в базе данных.
        Args:
            connection: Подключение к базе данных.
        Returns:
            None
        """
        logger.debug('Запуск программы получения рейтинга')
        articles = await self.get_articles_db(connection)
        result = await self.get_ratings(articles)
        await CardData(db=connection).update_rating(
            data=[(article_id, rating) for d in result for article_id, rating in d.items()])
