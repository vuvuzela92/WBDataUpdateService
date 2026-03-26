
from APIWildberries.analytics import AnalyticsWB
from DATABASE.database import Database
from DATABASE.postgresql.repositories.banned_products import BannedProductsRepository
from settings import get_wb_tokens


class BannedProductsService:
    async def create_banned_products(self):
        """Создать в БД заблокированные товары"""
        tokens = await get_wb_tokens()
        data = []
        for k, v in tokens.items():
            unit = AnalyticsWB(v)
            response = await unit.get_banned_products()

            if response is not None:
                for item in response.report:
                    data.append((k, item.brand, item.nmId, item.title, item.vendorCode, item.reason))

        async with Database() as connection:
            repo = BannedProductsRepository(connection)
            await repo.create_banned_product(data)

    async def truncate_table_banned_products(self):
        """Отчистить таблицу с заблокированными продуктами """
        async with Database() as connection:
            repo = BannedProductsRepository(connection)
            await repo.truncate_banned_products()
