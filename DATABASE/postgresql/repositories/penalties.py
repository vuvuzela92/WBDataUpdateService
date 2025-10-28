from DATABASE.database import Database


class PenaltyRepository:
    def __init__(self, db: Database):
        self.db = db

    async def update_penalties(self):
        query = """
            REFRESH MATERIALIZED VIEW CONCURRENTLY public.penalties_mv;
        """
        await self.db.execute(query)
