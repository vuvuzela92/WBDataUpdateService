


from DATABASE.database import Database
from DATABASE.postgresql.repositories.wb_feedbacks import WBFeedbacks


class WBFeedbacksService:


    async def get_reviews_count_data_for_unit_sheet(self) -> dict[str, dict[str, int]]:
        """Собирает данные об отзывах по артикулу в формате {артикул в str формате: {"Кол-во отзывов ВБ": количество отзывов}}"""
        async with Database() as connection:
            wb_feedbacks = WBFeedbacks(db=connection)
            reviews_count  = await wb_feedbacks.get_feedbacks_count_by_nmid()

        # result = { str(nm_id): {"Кол-во отзывов ВБ": count} for nm_id, count in reviews_count.items() }
        result = { str(nm_id): {"Кол-во отзывов WB": count} for nm_id, count in reviews_count.items() }
        return result
