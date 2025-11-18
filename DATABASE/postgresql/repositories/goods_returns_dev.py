from datetime import datetime
from pprint import pprint

from utils import formated_datetime


class GoodsReturnsDev:
    """Таблица goods_returns_dev
        srid TEXT PRIMARY KEY,
        account  varchar(255) NULL,
        barcode  varchar(255) NULL,
        brand  varchar(255) NULL,
        dst_office_address TEXT,
        "date" timestamp NULL,
        dst_office_id INTEGER,
        nm_id INTEGER,
        order_dt DATE,
        order_id INTEGER,
        return_type  varchar(255) NULL,
        shk_id BIGINT,
        sticker_id  varchar(255) NULL,
        subject_name  varchar(255) NULL,
        tech_size  varchar(255) NULL,
        reason TEXT,
        is_status_active INTEGER,
        is_received bool DEFAULT false NULL
    """

    def __init__(self, db):
        self.db = db

    async def upsert_goods_returns_data(self, returns_data: list[dict]):
        # Подготовка данных для основной таблицы
        data_to_update = []
        srids = []
        for account_data in returns_data:
            for seller_name, data in account_data.items():
                for item in data['report']:
                    data_to_update.append(
                        (
                            item["srid"],
                            seller_name,
                            item["barcode"],
                            item["brand"],
                            item["dstOfficeAddress"],
                            item["dstOfficeId"],
                            item["nmId"],
                            datetime.strptime(item["orderDt"], '%Y-%m-%d').date(),
                            item["orderId"],
                            item["returnType"],
                            item["shkId"],
                            item["stickerId"],
                            item["subjectName"],
                            item["techSize"],
                            item["reason"],
                            item["isStatusActive"],
                            # return_data['status'],
                            # return_data['readyToReturnDt'],
                            # return_data['expiredDt'],
                            # return_data['completedDt'],
                        )
                    )
                    # Получаем текущие статусы для всех SRID одним запросом
                    srids.append(item['srid'])

        pprint(data_to_update)
        print(len(data_to_update))
        async with self.db.acquire() as conn:
            async with conn.transaction():
                # Пакетная вставка в returns_main
                await conn.executemany("""
                    INSERT INTO goods_returns_dev (
                        srid, account, barcode, brand, dst_office_address, dst_office_id,
                        nm_id, order_dt, order_id, return_type, shk_id, sticker_id,
                        subject_name, tech_size, reason, is_status_active
                    ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
                    ON CONFLICT (srid) DO UPDATE SET
                        account = EXCLUDED.account,
                        barcode = EXCLUDED.barcode,
                        brand = EXCLUDED.brand,
                        dst_office_address = EXCLUDED.dst_office_address,
                        dst_office_id = EXCLUDED.dst_office_id,
                        nm_id = EXCLUDED.nm_id,
                        order_dt = EXCLUDED.order_dt,
                        order_id = EXCLUDED.order_id,
                        return_type = EXCLUDED.return_type,
                        shk_id = EXCLUDED.shk_id,
                        sticker_id = EXCLUDED.sticker_id,
                        subject_name = EXCLUDED.subject_name,
                        tech_size = EXCLUDED.tech_size,
                        reason = EXCLUDED.reason,
                        is_status_active = EXCLUDED.is_status_active;
                """, data_to_update)

                current_statuses = await conn.fetch("""
                    SELECT DISTINCT ON (srid) srid, status
                    FROM goods_returns_status_history
                    WHERE srid = ANY($1::text[])
                    ORDER BY srid, status_dt DESC;
                """, srids)

                status_map = {row["srid"]: row["status"] for row in current_statuses}

                # Формируем записи для вставки в историю (только новые/измененные статусы)
                status_records = []
                for account_data in returns_data:
                    for seller_name, data in account_data.items():
                        for return_data in data['report']:

                            srid = return_data["srid"]
                            current_status = return_data["status"]
                            last_status = status_map.get(srid)

                            if last_status != current_status:
                                status_records.append((
                                    srid,
                                    current_status,
                                    formated_datetime(return_data["completedDt"]),
                                    formated_datetime(return_data["expiredDt"]),
                                    formated_datetime(return_data["readyToReturnDt"])
                                ))

                # Пакетная вставка новых статусов
                if status_records:
                    await conn.executemany("""
                        INSERT INTO goods_returns_status_history (
                            srid, status, completed_dt, expired_dt, ready_to_return_dt
                        ) VALUES ($1, $2, $3, $4, $5);
                    """, status_records)
