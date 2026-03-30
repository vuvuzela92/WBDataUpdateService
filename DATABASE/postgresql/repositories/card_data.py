from pprint import pprint

import asyncpg


class CardData:
    """Таблица card_data
        article_id
        barcode
        commission_wb
        height
        length
        width
        local_vendor_code
        logistic_from_wb_wh_to_opp
        photo
        discount
        price
        subject_name
        rating
    """

    def __init__(self, db):
        self.db = db

    async def update_managers(self, data):
        query = """
            UPDATE card_data
            SET manager = $2,
                local_card_name = $3
            WHERE article_id = $1;
        """
        await self.db.executemany(query, data)

    async def get_card_data(self):
        query = """
        SELECT * FROM card_data;"""
        result = await self.db.fetch(query)
        return result

    async def update_card_data(self, data):
        query = """
        INSERT INTO card_data (article_id, barcode, commission_wb, discount, height, length, 
                                logistic_from_wb_wh_to_opp, photo_link, price, subject_name,
                                width, last_update_time, weight_brutto, chrt_id,
                                wb_name, wb_description, vat_rate)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
        ON CONFLICT (article_id) DO UPDATE 
        SET barcode = COALESCE(card_data.barcode, EXCLUDED.barcode),
            commission_wb = EXCLUDED.commission_wb,
            discount = EXCLUDED.discount,
            height = EXCLUDED.height,
            length = EXCLUDED.length,
            logistic_from_wb_wh_to_opp = EXCLUDED.logistic_from_wb_wh_to_opp,
            photo_link = EXCLUDED.photo_link,
            price = EXCLUDED.price,
            subject_name = EXCLUDED.subject_name,
            width = EXCLUDED.width,
            last_update_time = EXCLUDED.last_update_time,
            weight_brutto = EXCLUDED.weight_brutto,
            chrt_id = EXCLUDED.chrt_id,
            wb_name = EXCLUDED.wb_name,
            wb_description = EXCLUDED.wb_description,
            vat_rate = EXCLUDED.vat_rate;                 
        """
        await self.db.executemany(query, data)

    async def update_rating(self, data):
        query = """
        INSERT INTO card_data (article_id, rating)
        VALUES ($1, $2)
        ON CONFLICT (article_id) DO UPDATE 
        SET rating = EXCLUDED.rating;
        """
        await self.db.executemany(query, data)

    async def get_subject_name_to_article(self, article_ids: list):
        query = """
        SELECT subject_name, article_id FROM card_data
        WHERE article_id = ANY($1)
        """
        return await self.db.fetch(query, article_ids)

    async def get_lk_barcodes_articles(self):
        query = """
        SELECT a.account, cd.article_id, cd.barcode FROM article as a
        JOIN card_data as cd ON a.nm_id = cd.article_id;
        """
        result = await self.db.fetch(query)
        return result

    @staticmethod
    def lk_barcodes_articles_dict(data: list):
        result_data = {}
        for record in data:
            account = record['account']
            article_id = int(record['article_id'])
            barcode = str(record['barcode'])
            if None not in (article_id, account, barcode):
                if account not in result_data:
                    result_data[account] = {}
                result_data[account].update({barcode: article_id})
        return result_data
