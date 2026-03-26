from DATABASE.postgresql.models.banned_products import BannedProductDB


class BannedProductsRepository:
    """Таблица заблокированных продуктов"""

    def __init__(self, db):
        self.db = db

    async def update_banned_products(self, data: list[tuple]):
        """Добавить заблокированные продукты в БД."""
        query = """
                INSERT INTO banned_products (wb_account, brand, nm_id, title, vendor_code, reason)
                VALUES ($1, $2, $3, $4, $5, $6)
                ON CONFLICT (nm_id) DO UPDATE
                SET
                    wb_account = EXCLUDED.wb_account,
                    brand = EXCLUDED.brand,
                    title = EXCLUDED.title,
                    vendor_code = EXCLUDED.vendor_code,
                    reason = EXCLUDED.reason; 
        """
        await self.db.executemany(query, data)

    async def get_banned_products(self):
        """Получить все заблокированные продукты."""
        rows = await self.db.fetch("SELECT * FROM banned_products;")
        return [BannedProductDB(**row) for row in rows]
    
    async def delete_banned_product(self, nm_ids):
        if not nm_ids:
            return

        query = """
            DELETE FROM banned_products
            WHERE nm_id = ANY($1)
        """
        await self.db.execute(query, nm_ids)
