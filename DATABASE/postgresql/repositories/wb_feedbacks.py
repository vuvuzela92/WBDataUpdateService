

class WBFeedbacks:

    def __init__ (self, db):
        self.db = db

    async def get_feedbacks_count_by_nmid (self) -> dict[int, int]:
        """ считает количество отзывов по артикулу из таблицы wb_feedbacks.
        отзывы без текста тоже считаем!"""

        query = """
            SELECT
                nmid AS nm_id,
                COUNT(*) AS reviews_count
            FROM wb_feedbacks
            GROUP BY nmid
            """
        rows = await self.db.fetch(query)
        result = {
            row["nm_id"]: row["reviews_count"]
            for row in rows}
        return result
