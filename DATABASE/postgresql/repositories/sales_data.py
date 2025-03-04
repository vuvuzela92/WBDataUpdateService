import asyncio
import datetime
from logger import app_logger as logger

import asyncpg


class SalesTable:
    def __init__(self, db):
        self.db = db

    async def get_latest_30_days(self, days=30):

        query = """
        WITH latest_dates AS (
            SELECT DISTINCT date
            FROM sales
            ORDER BY date DESC
            LIMIT $1
        )
        SELECT 
            article_id,
            to_char(date, 'DD.MM') AS date,
            SUM(price_with_disc) AS pwd, count(article_id) as count_sales
        FROM sales
        WHERE date IN (SELECT date FROM latest_dates)
        GROUP BY article_id, date;
        """
        result = await self.db.fetch(query, days)

        return result

    async def get_group_data(self, day):
        day_format = datetime.datetime.strptime(day, "%Y-%m-%d").date()
        logger.info(f"day_format : {day_format}")
        #  to_char("date", 'DD.MM') другой формат
        query = f"""
            SELECT article_id, sum (price_with_disc) as sum_pwd, count(article_id) as count_sales, "date" 
                FROM sales 
                WHERE sale_id LIKE 'S%' AND "date"= $1
            GROUP BY article_id, "date"
            ORDER BY sum_pwd asc ;
            """

        result = await self.db.fetch(query, day_format)
        return result

    async def add_data(self, data):
        async with self.db.transaction():
            insert_data = []
            for item in data:
                insert_data.append((
                    datetime.datetime.strptime(item['date'].split('T')[0], '%Y-%m-%d').date(),  # Извлекаем только дату
                    datetime.datetime.strptime(item['date'], '%Y-%m-%dT%H:%M:%S'),
                    datetime.datetime.strptime(item['lastChangeDate'], '%Y-%m-%dT%H:%M:%S'),
                    item['warehouseName'], item['warehouseType'], item['countryName'],
                    item['oblastOkrugName'], item['regionName'], item['supplierArticle'], item['nmId'],
                    item['barcode'], item['category'], item['subject'], item['brand'], item['techSize'],
                    item['incomeID'], item['isSupply'],
                    item['isRealization'], item['totalPrice'], item['discountPercent'], item['spp'],
                    item['paymentSaleAmount'], item['forPay'], item['finishedPrice'], item['priceWithDisc'],
                    item['saleID'], item['orderType'], item['sticker'], item['gNumber'], item['srid']
                ))

            # SQL-запрос для вставки данных
            query = """
            INSERT INTO sales (
                date, date_from, last_change_date, warehouse_name, warehouse_type, country_name, oblast_okrug_name, region_name,
                supplier_article, article_id, barcode, category, subject, brand, tech_size, income_id, is_supply,
                is_realization, total_price, discount_percent, spp, payment_sale_amount, for_pay, finished_price,
                price_with_disc, sale_id, order_type, sticker, g_number, srid )
                SELECT
                    $1::DATE, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30
                    WHERE EXISTS (SELECT 1 FROM article WHERE nm_id = $10);
                """

            # Пакетная вставка данныхd
            try:
                await self.db.executemany(query, insert_data)
            except asyncpg.exceptions.UniqueViolationError as e:
                logger.exception(f"Unique violation error: {e}")

