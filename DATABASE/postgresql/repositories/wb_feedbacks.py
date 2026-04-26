

class WBFeedbacks:

    def __init__ (self, db):
        self.db = db

    async def get_feedbacks_count_by_nmid (self) -> dict[int, int]:
        """Считает количество отзывов по артикулу из таблицы wb_feedbacks.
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

    async def get_avg_rating_by_nmid(self) -> list[tuple[int, float]]:
        """Возвращает среднее значение productvaluation по каждому nmid.
        Только для артикулов, присутствующих в таблице article."""
        query = """
            SELECT
                wf.nmid,
                ROUND(AVG(wf.productvaluation)::numeric, 1) AS avg_rating
            FROM wb_feedbacks wf
            INNER JOIN article a ON a.nm_id = wf.nmid
            WHERE wf.productvaluation IS NOT NULL
            GROUP BY wf.nmid
        """
        rows = await self.db.fetch(query)
        return [(row["nmid"], float(row["avg_rating"])) for row in rows]
