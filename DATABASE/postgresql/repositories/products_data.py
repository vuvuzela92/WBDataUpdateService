from asyncpg import Pool

from DATABASE.postgresql.models.products_data import ProductWBGroup
from DATABASE.database import Database


class ProducsDataRepository:
    def __init__(self, db: Database):
        self.db = db

    async def get_list(self) ->  list[ProductWBGroup]:
        query = """
            SELECT
                product_id,
                wb_group_id
            FROM products_data
            WHEER wb_group_id IS NOT NULL
            ORDER BY wb_group_id ASC;
        """

        rows = await self.db.fetch(query)

        return [ProductWBGroup(**row) for row in rows]
