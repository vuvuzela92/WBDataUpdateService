from DATABASE.database import Database


class ProductWBHealthAnalyticsRepo:
    def __init__(self, db: Database):
        self.db = db

    async def refresh(self):
        query = """
            REFRESH MATERIALIZED VIEW CONCURRENTLY public.mv_wb_product_health_analytics;
        """
        await self.db.execute(query)
