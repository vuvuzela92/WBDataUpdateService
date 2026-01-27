from DATABASE.database import Database


class FinReportRepository:
    def __init__(self, db: Database):
        self.db = db

    async def update_penalties(self):
        query = """
            REFRESH MATERIALIZED VIEW CONCURRENTLY public.penalties_mv;
        """
        await self.db.execute(query)

    async def update_buyout_return_percent(self):
        query = """
            REFRESH MATERIALIZED VIEW CONCURRENTLY public.buyout_return_percent_mv;
        """
        await self.db.execute(query)
