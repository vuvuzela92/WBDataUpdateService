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
                # Step 1: Create a temporary table with the same structure as assembly_task
                create_temp_table_query = '''
                CREATE TEMPORARY TABLE temp_assembly_task AS
                SELECT task_id, article_id, vendor_code, date, wb_created_at, supply_id, order_uid, rid
                FROM assembly_task
                WHERE FALSE;
                '''
                await self.db.execute(create_temp_table_query)

                # Step 2: Insert data into the temporary table
                await self.db.copy_records_to_table('temp_assembly_task', records=data)

                # Step 3: Insert into assembly_task from temp_assembly_task where article_id exists in article
                insert_query = '''
                INSERT INTO assembly_task (task_id, article_id, vendor_code, date, wb_created_at, supply_id, order_uid, rid)
                SELECT task_id, article_id, vendor_code, date, wb_created_at, supply_id, order_uid, rid
                FROM temp_assembly_task
                WHERE EXISTS (
                    SELECT 1
                    FROM article
                    WHERE article.nm_id = temp_assembly_task.article_id
                )
                ON CONFLICT (task_id) DO NOTHING;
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
