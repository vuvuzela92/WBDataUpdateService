class CurrentRealFbsStocksQuantity:
    """Таблица current_real_fbs_stocks_qty
        local_vendor_code
        stocks_quantity
        updated_data_time
        created_at
    """

    def __init__(self, db):
        self.db = db

    async def get_quantity_data(self):
        query = """
        SELECT * FROM current_real_fbs_stocks_qty"""
        result = await self.db.fetch(query)
        return result

    async def update_data(self, data):
        query = """
        INSERT INTO current_real_fbs_stocks_qty (local_vendor_code, stocks_quantity, updated_data_time)
        VALUES ($1, $2, $3)
        ON CONFLICT (local_vendor_code) DO UPDATE 
        SET stocks_quantity = EXCLUDED.stocks_quantity,
            updated_data_time = EXCLUDED.updated_data_time
        """
        await self.db.executemany(query, data)
