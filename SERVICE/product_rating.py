from typing import Any

from DATABASE.postgresql.repositories.card_data import CardData
from DATABASE.postgresql.repositories.wb_feedbacks import WBFeedbacks
from logger import app_logger as logger


class UpdateRating:

    async def main(self, connection: Any) -> None:
        logger.info('Получение среднего рейтинга из wb_feedbacks')
        data = await WBFeedbacks(connection).get_avg_rating_by_nmid()
        logger.info(f'Получено {len(data)} записей, обновление card_data')
        await CardData(db=connection).update_rating(data=data)
