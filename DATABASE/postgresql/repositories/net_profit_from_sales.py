import datetime


class NetProfitFromSalesTable:
    def __init__(self, db):
        self.db = db

    async def get_buyouts_count_by_day(self, day):
        """получение данных по количеству выкупов + wild (таблица article)"""
        query = """
        SELECT nm_id, local_vendor_code, count_by_sales, date FROM article 
                INNER JOIN net_profit_from_sales 
        ON article.nm_id = net_profit_from_sales.article_id 
        WHERE net_profit_from_sales."date" = $1;
        """
        result = await self.db.fetch(query, day)

    async def get_buyouts_count_by_interval_days(self, day_start, day_end):
        query = """
        SELECT nm_id, local_vendor_code, count_by_sales, date 
        FROM article 
        INNER JOIN net_profit_from_sales 
        ON article.nm_id = net_profit_from_sales.article_id 
        WHERE net_profit_from_sales."date" BETWEEN $1 AND $2;
        """
        result = await self.db.fetch(query, day_start, day_end)

        return result

    async def get_latest_30_days(self, days=30):
        query = """
        WITH latest_dates AS (
            SELECT DISTINCT date
            FROM net_profit_from_sales
            ORDER BY date DESC
            LIMIT $1
        )
        SELECT 
            article_id,
            date ,
            result_net_profit, sum_by_sales
        FROM net_profit_from_sales
        WHERE date IN (SELECT date FROM latest_dates);
        """
        result = await self.db.fetch(query, days)

        return result

    async def add_data(self, data):
        query = """
        INSERT INTO net_profit_from_sales (
        article_id, date, count_by_sales, sum_by_sales, percent_by_conditions, tax, cost_in_purchase, result_net_profit
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        ON CONFLICT (date, article_id) DO UPDATE SET
            count_by_sales = EXCLUDED.count_by_sales,
            sum_by_sales = EXCLUDED.sum_by_sales,
            percent_by_conditions = EXCLUDED.percent_by_conditions,
            tax = EXCLUDED.tax,
            cost_in_purchase = EXCLUDED.cost_in_purchase,
            result_net_profit = EXCLUDED.result_net_profit ;
        """
        # Вставляем данные пакетами
        batch_size = 1000  # Размер пакета
        for i in range(0, len(data), batch_size):
            batch = data[i:i + batch_size]
            await self.db.executemany(query, [
                (
                    item['article_id'], datetime.datetime.strptime(item['date'], '%Y-%m-%d').date(),
                    item['count_by_sales'], item['sum_by_sales'], item['percent_by_conditions'],
                    item['tax'], item['cost_in_purchase'], item['result_net_profit']
                )
                for item in batch
            ])
