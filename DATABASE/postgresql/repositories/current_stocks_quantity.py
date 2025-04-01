import asyncpg


class CurrentStocksQuantity:
    """Таблица current_stocks_quantity
        id
        article_id
        quantity_type
        quantity
        created_at
        updated_data_time
    """

    def __init__(self, db):
        self.db = db

    async def get_quantity_data(self):
        query = """
        SELECT * FROM current_stocks_quantity"""
        result = await self.db.fetch(query)
        return result

    async def update_quantity_data(self, data):

        query = """
        INSERT INTO current_stocks_quantity (article_id, barcode, quantity_type,quantity, updated_data_time)
        VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (article_id,quantity_type, barcode) DO UPDATE 
        SET quantity_type = EXCLUDED.quantity_type,
            quantity = EXCLUDED.quantity,
            updated_data_time = EXCLUDED.updated_data_time;                   
        """
        await self.db.executemany(query, data)
