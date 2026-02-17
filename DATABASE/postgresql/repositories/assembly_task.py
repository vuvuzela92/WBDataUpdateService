import datetime

import asyncpg
from dateutil.utils import today

from logger import app_logger as logger


class AssemblyTaskTable:
    """Таблица assembly_task
     task_id
     article_id
     vendor_code
     date
     supply_id
     order_uid
     rid
    """

    def __init__(self, db):
        self.db = db

    async def update_supply_data(self, data_to_update):
        query = f"""
        INSERT INTO supply_fulfillment_by_seller
        (supply_id, account, name, destination_office_id, cargo_type, done, wb_created_at, closed_at, scan_dt, reject_dt, reject_reason, updated_datetime)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
        ON CONFLICT (supply_id) DO UPDATE 
        SET supply_id = EXCLUDED.supply_id,
            account = EXCLUDED.account,
            name = EXCLUDED.name,
            destination_office_id = EXCLUDED.destination_office_id,
            cargo_type = EXCLUDED.cargo_type,
            done = EXCLUDED.done,
            wb_created_at = EXCLUDED.wb_created_at,
            closed_at = EXCLUDED.closed_at,
            scan_dt = EXCLUDED.scan_dt,
            reject_dt = EXCLUDED.reject_dt,
            reject_reason = EXCLUDED.reject_reason,
            updated_datetime = EXCLUDED.updated_datetime;
        """
        await self.db.executemany(query, data_to_update)

    async def get_data(self):
        query = """
        SELECT article.account, assembly_task.task_id FROM assembly_task
        INNER JOIN article ON article.nm_id = assembly_task.article_id;
        """
        result = await self.db.fetch(query=query)
        return result

    # async def add_data(self, data):
    #     query = '''
    #     INSERT INTO assembly_task (task_id, article_id, vendor_code, date, supply_id, order_uid, rid)
    #     VALUES ($1, $2, $3, $4, $5, $6, $7)
    #     ON CONFLICT (task_id) DO NOTHING
    #     '''
    #     try:
    #         await self.db.executemany(query, data)
    #     except asyncpg.exceptions.PostgresError as e:
    #         print(f'Ошибка при вставке данных: {e}')
    async def add_data(self, data):
        async with self.db.transaction():
            try:
                # Дедупликация данных - оставляем только последнюю запись для каждого task_id
                unique_data = {}
                for record in data:
                    task_id = record[0]  # предполагая, что task_id первый в кортеже
                    unique_data[task_id] = record
                deduplicated_data = list(unique_data.values())

                logger.info(f"Original records: {len(data)}, After deduplication: {len(deduplicated_data)}")

                # Step 1: Create a temporary table
                create_temp_table_query = '''
                CREATE TEMPORARY TABLE temp_assembly_task AS
                SELECT task_id, article_id, vendor_code, date, wb_created_at, supply_id, order_uid, rid,
                       scan_price, color_code, warehouse_id, office_id, chrt_id, price, converted_price,
                       currency_code, converted_currency_code, cargo_type, full_address, longitude, latitude, is_zero_address
                FROM assembly_task
                WHERE FALSE;
                '''
                await self.db.execute(create_temp_table_query)

                # Step 2: Insert DEDUPLICATED data into the temporary table
                await self.db.copy_records_to_table('temp_assembly_task', records=deduplicated_data)

                # Step 3: Insert into assembly_task from temp_assembly_task where article_id exists in article
                insert_query = '''
                INSERT INTO assembly_task (
                    task_id, article_id, vendor_code, date, wb_created_at, supply_id, order_uid, rid,
                    scan_price, color_code, warehouse_id, office_id, chrt_id, price, converted_price,
                    currency_code, converted_currency_code, cargo_type, full_address, longitude, latitude, is_zero_address
                )
                SELECT 
                    task_id, 
                    -- Берем article_id только если он существует в таблице article, иначе NULL
                    CASE 
                        WHEN EXISTS (SELECT 1 FROM article WHERE article.nm_id = temp_assembly_task.article_id)
                        THEN temp_assembly_task.article_id
                        ELSE NULL
                    END as article_id,
                    vendor_code, date, wb_created_at, supply_id, order_uid, rid,
                    scan_price, color_code, warehouse_id, office_id, chrt_id, price, converted_price,
                    currency_code, converted_currency_code, cargo_type, full_address, longitude, latitude, is_zero_address
                FROM temp_assembly_task
                ON CONFLICT (task_id) DO UPDATE SET
                    article_id = EXCLUDED.article_id,
                    vendor_code = EXCLUDED.vendor_code,
                    date = EXCLUDED.date,
                    wb_created_at = EXCLUDED.wb_created_at,
                    supply_id = EXCLUDED.supply_id,
                    order_uid = EXCLUDED.order_uid,
                    rid = EXCLUDED.rid,
                    scan_price = EXCLUDED.scan_price,
                    color_code = EXCLUDED.color_code,
                    warehouse_id = EXCLUDED.warehouse_id,
                    office_id = EXCLUDED.office_id,
                    chrt_id = EXCLUDED.chrt_id,
                    price = EXCLUDED.price,
                    converted_price = EXCLUDED.converted_price,
                    currency_code = EXCLUDED.currency_code,
                    converted_currency_code = EXCLUDED.converted_currency_code,
                    cargo_type = EXCLUDED.cargo_type,
                    full_address = EXCLUDED.full_address,
                    longitude = EXCLUDED.longitude,
                    latitude = EXCLUDED.latitude,
                    is_zero_address = EXCLUDED.is_zero_address;
                '''
                await self.db.execute(insert_query)

                # Step 4: Select and output invalid article_id's
                select_invalid_article_ids_query = '''
                SELECT article_id
                FROM temp_assembly_task
                WHERE NOT EXISTS (
                    SELECT 1
                    FROM article
                    WHERE article.nm_id = temp_assembly_task.article_id
                );
                '''
                invalid_article_ids = await self.db.fetch(select_invalid_article_ids_query)
                invalid_article_ids_list = [row['article_id'] for row in invalid_article_ids]
                logger.info(f"Invalid article_id's: {invalid_article_ids_list}")

                # Step 5: Drop the temporary table
                drop_temp_table_query = '''
                DROP TABLE temp_assembly_task;
                '''
                await self.db.execute(drop_temp_table_query)

            except asyncpg.exceptions.PostgresError as e:
                logger.error(f'Ошибка при вставке данных: {e}')
                raise  # Re-raise the exception to handle the rollback

    async def get_supply_data(self):
        query = """
        SELECT DISTINCT 
            osl.supply_id,
            osl.account
        FROM (
            SELECT 
                supply_id,
                account,
                ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY created_at DESC, id DESC) as rn
            FROM public.order_status_log
            WHERE supply_id IS NOT NULL
        ) osl
        LEFT JOIN public.supply_fulfillment_by_seller sfbs 
            ON osl.supply_id = sfbs.supply_id
        WHERE osl.rn = 1
            AND (sfbs.supply_id IS NULL OR sfbs.done = false)
        ORDER BY osl.account, osl.supply_id;
        """
        result = await self.db.fetch(query=query)
        result_data = {}
        for res in result:
            account = str(res['account']).capitalize()
            supply_id = res['supply_id']

            if account not in result_data:
                result_data[account] = []
            result_data[account].append(supply_id)

        return result_data

    async def get_hanging_assembly_task(self):
        query = """
        --Вот запрос для сверки
        WITH latest_assembly AS (
            SELECT DISTINCT ON (a.id)
                 a.id,
                 a.nm_id,
                 a.local_vendor_code,
                 a.supplier_status,
                 a.wb_status,
                 a.created_at_db,
                 a.created_at as created_at_wb
            FROM public.assembly_task_status_model a
            ORDER BY a.id, a.created_at_db DESC
        ),
        latest_order_log AS (
            SELECT DISTINCT ON (o.order_id)
                 o.order_id,
                 o.status AS order_log_status,
                 o.created_at AS order_log_time
            FROM public.order_status_log o
            ORDER BY o.order_id, o.created_at DESC
        )
        SELECT la.id AS order_id,
             la.nm_id,
             la.local_vendor_code,
             la.supplier_status,
             la.wb_status,
             la.created_at_db AS assembly_status_time,
             lo.order_log_status,
             lo.order_log_time,
             la.created_at_wb
        FROM latest_assembly la
        INNER JOIN latest_order_log lo
                ON la.id = lo.order_id
          where la.wb_status in ('waiting', 'new')
          AND lo.order_log_status IN ('FICTITIOUS_DELIVERED', 'IN_HANGING_SUPPLY', 'IN_TECHNICAL_SUPPLY', 'NEW')
        ORDER BY lo.order_log_time desc;

        """
        result = await self.db.fetch(query)
        return result