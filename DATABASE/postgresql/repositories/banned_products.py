
class BannedProductsRepository:
    """Таблица заблокированных продуктов"""

    def __init__(self, db):
        self.db = db

    async def create_banned_product(self, data: list[tuple]):
        """Создать заблокированный продукт в БД"""
        query ="""
               INSERT INTO banned_products (wb_account, brand, nm_id, title, vendor_code, reason)
               VALUES ($1, $2, $3, $4, $5, $6); 
               """
        await self.db.executemany(query, data)

    async def truncate_banned_products(self):
        """очистить таблицу заблокированных продуктов"""
        await self.db.execute("TRUNCATE TABLE banned_products;")
