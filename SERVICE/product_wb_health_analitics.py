from DATABASE.database import Database
from DATABASE.postgresql.repositories.product_wb_health_analitics import ProductWBHealthAnalyticsRepo


class ProductWBHealthAnalyticsService:

    @staticmethod
    async def refresh():
        async with Database() as connection:
            repository = ProductWBHealthAnalyticsRepo(connection)
            await repository.refresh()
