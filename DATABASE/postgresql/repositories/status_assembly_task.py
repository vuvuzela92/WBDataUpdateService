import asyncpg
from datetime import datetime, timedelta
from logger import app_logger as logger


class StatusAssemblyTaskTable:
    """Таблица status_assembly_task
     assembly_task_id
     wb_status
     supplier_status
     created_at
     update_datetime
    """

    def __init__(self, db):
        self.db = db

    async def get_status_data(self):
        pass

    async def update_historical_statuses_of_assembly_tasks(self,data):
        async with self.db.transaction():
            try:
                insert_query = '''
                INSERT INTO public.historical_statuses_of_assembly_tasks (
                    assembly_task_id, 
                    supplier_status,
                    wb_status, 
                    update_datetime
                ) 
                VALUES ($1, $2, $3, $4)
                ON CONFLICT (assembly_task_id, wb_status, supplier_status) 
                DO UPDATE SET 
                    update_datetime = EXCLUDED.update_datetime;
                '''
                await self.db.executemany(insert_query,data)

            except asyncpg.exceptions.PostgresError as e:
                logger.error(f'Ошибка при вставке данных: {e}')
                raise  # Re-raise the exception to handle the rollback

    async def get_count_status_data_by_wild(self):
        query = """
            select a.local_vendor_code,
        COUNT(*) AS total_rows,
        COUNT(CASE
                  WHEN wb_status IN ('canceled', 'declined_by_client')
                  THEN 1
                  ELSE NULL
              END) AS canceled_count
        FROM
            status_assembly_task sat
        JOIN
            assembly_task at ON sat.assembly_task_id = at.task_id 
        JOIN
            article a ON at.article_id = a.nm_id
        GROUP BY
            a.local_vendor_code; 
        """
        result = await self.db.fetch(query=query)
        return result

    async def update_data(self, data):
        async with self.db.transaction():
            try:
                # Step 1: Create a temporary table with the same structure as assembly_task
                create_temp_table_query = '''
                CREATE TEMPORARY TABLE temp_assembly_task_status AS
                SELECT assembly_task_id, supplier_status, wb_status, update_datetime
                FROM status_assembly_task
                WHERE FALSE;
                '''
                await self.db.execute(create_temp_table_query)

                # Step 2: Insert data into the temporary table
                # columns = ['task_id', 'article_id', 'vendor_code', 'date', 'supply_id', 'order_uid', 'rid']
                # records = [[record[col] for col in columns] for record in data]
                await self.db.copy_records_to_table('temp_assembly_task_status', records=data)

                # Step 3: Insert into assembly_task from temp_assembly_task where article_id exists in article
                insert_query = '''
                INSERT INTO status_assembly_task (assembly_task_id, supplier_status, wb_status, update_datetime)
                SELECT assembly_task_id, supplier_status, wb_status, update_datetime
                FROM temp_assembly_task_status
                WHERE EXISTS (
                    SELECT 1
                    FROM assembly_task
                    WHERE assembly_task.task_id = temp_assembly_task_status.assembly_task_id
                )
                ON CONFLICT (assembly_task_id) DO UPDATE SET
                    supplier_status = EXCLUDED.supplier_status,
                    wb_status = EXCLUDED.wb_status,
                    update_datetime = EXCLUDED.update_datetime
                ;
                '''
                await self.db.execute(insert_query)

                # Step 4: Select and output invalid article_id's
                select_invalid_article_ids_query = '''
                SELECT assembly_task_id
                FROM temp_assembly_task_status
                WHERE NOT EXISTS (
                    SELECT 1
                    FROM assembly_task
                    WHERE assembly_task.task_id = temp_assembly_task_status.assembly_task_id
                );
                '''
                invalid_article_ids = await self.db.fetch(select_invalid_article_ids_query)
                invalid_article_ids_list = [row['assembly_task_id'] for row in invalid_article_ids]
                logger.info(f"Invalid assembly_task_id's: {invalid_article_ids_list}")

                # Step 5: Drop the temporary table
                drop_temp_table_query = '''
                DROP TABLE temp_assembly_task_status;
                '''
                await self.db.execute(drop_temp_table_query)

            except asyncpg.exceptions.PostgresError as e:
                logger.error(f'Ошибка при вставке данных: {e}')
                raise  # Re-raise the exception to handle the rollback

    async def get_last_assembly_tasks(self, last_days=11):
        cutoff_date = datetime.now() - timedelta(days=last_days)

        query = """
        SELECT account, local_vendor_code, task_id, wb_status, supplier_status, wb_created_at FROM assembly_task 
        JOIN article ON article.nm_id=assembly_task.article_id 
        JOIN status_assembly_task ON status_assembly_task.assembly_task_id= assembly_task.task_id
        WHERE assembly_task.wb_created_at >= $1;
        """
        return await self.db.fetch(query, cutoff_date)

    async def get_group_state_data_by_wild(self):
        """Получение сгруппированных данных по wild'у и аккаунту по сборочным заданиям"""
        query = """
               SELECT
                account,
                local_vendor_code,
                SUM(CASE
                        WHEN wb_status = 'waiting' AND supplier_status = 'new' THEN 1
                        ELSE 0
                    END) AS new_assembly_t,
                SUM(CASE
                        WHEN wb_status = 'waiting' AND supplier_status = 'confirm' THEN 1
                        ELSE 0
                    END) AS on_assembly,
                SUM(CASE
                        WHEN wb_status = 'waiting' AND supplier_status = 'complete' THEN 1
                        ELSE 0
                END) AS in_delivery,
                    SUM(CASE
                    WHEN wb_status = 'sorted' THEN 1
                    ELSE 0
                END) AS sorted_count,
                    SUM(CASE
                    WHEN wb_status = 'cancel' OR wb_status = 'canceled_by_client' OR wb_status = 'declined_by_client' OR wb_status = 'defect' THEN 1
                    ELSE 0
                END) AS canceled_count
            FROM	
                article a
            JOIN 
                assembly_task ast on a.nm_id = ast.article_id 
            JOIN
                status_assembly_task sast ON ast.task_id = sast.assembly_task_id
            GROUP BY
                account,
                local_vendor_code;
              """
        result = await self.db.fetch(query)
        return result

    async def get_group_hours_data_by_wild(self):
        # query = """
        # SELECT
        #   a.account,
        #   a.local_vendor_code,
        #   COUNT(CASE WHEN CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) >= 24
        #              AND CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) < 48
        #              THEN 1 ELSE NULL END) AS "24-48",
        #   COUNT(CASE WHEN CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) >= 48
        #              AND CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) < 72
        #              THEN 1 ELSE NULL END) AS "48-72",
        #   COUNT(CASE WHEN CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) >= 72
        #              AND CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) < 96
        #              THEN 1 ELSE NULL END) AS "72-96",
        #   COUNT(CASE WHEN CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) >= 96
        #              AND CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) < 120
        #              THEN 1 ELSE NULL END) AS "96-120",
        #   COUNT(CASE WHEN CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) >= 120
        #              AND CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) < 144
        #             THEN 1 ELSE NULL END) AS "120-144",
        #   COUNT(CASE WHEN CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) >= 144
        #              AND CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) < 168
        #              THEN 1 ELSE NULL END) AS "144-168",
        #   COUNT(CASE WHEN CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) >= 168
        #              AND CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) < 192
        #              THEN 1 ELSE NULL END) AS "168-192",
        #   COUNT(CASE WHEN CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) >= 192
        #              AND CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) < 216
        #              THEN 1 ELSE NULL END) AS "192-216",
        #   COUNT(CASE WHEN CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) >= 216
        #              AND CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) < 240
        #              THEN 1 ELSE NULL END) AS "216-240"
        # FROM
        #   assembly_task at
        #   JOIN article a ON a.nm_id = at.article_id
        #   JOIN status_assembly_task sat ON at.task_id = sat.assembly_task_id
        # WHERE
        #   sat.wb_status = 'waiting'
        #   AND sat.supplier_status IN ('new', 'confirm', 'complete')
        #   AND CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) <= 240
        # GROUP BY
        #   a.account,
        #   a.local_vendor_code;
        # """
        query = """
                WITH all_combinations AS (
            SELECT DISTINCT
                a.account,
                a.local_vendor_code
            FROM
                article a
        ),
        hourly_data AS (
            SELECT
                a.account,
                a.local_vendor_code,
                COUNT(CASE WHEN CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) >= 24
                           AND CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) < 48
                           THEN 1 END) AS "24-48",
                COUNT(CASE WHEN CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) >= 48
                           AND CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) < 72
                           THEN 1 END) AS "48-72",
                COUNT(CASE WHEN CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) >= 72
                           AND CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) < 96
                           THEN 1 END) AS "72-96",
                COUNT(CASE WHEN CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) >= 96
                           AND CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) < 120
                           THEN 1 END) AS "96-120",
                COUNT(CASE WHEN CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) >= 120
                           AND CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) < 144
                           THEN 1 END) AS "120-144",
                COUNT(CASE WHEN CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) >= 144
                           AND CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) < 168
                           THEN 1 END) AS "144-168",
                COUNT(CASE WHEN CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) >= 168
                           AND CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) < 192
                           THEN 1 END) AS "168-192",
                COUNT(CASE WHEN CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) >= 192
                           AND CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) < 216
                           THEN 1 END) AS "192-216",
                COUNT(CASE WHEN CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) >= 216
                           AND CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) < 240
                           THEN 1 END) AS "216-240"
            FROM
                assembly_task at
            JOIN article a ON a.nm_id = at.article_id
            JOIN status_assembly_task sat ON at.task_id = sat.assembly_task_id
            WHERE
                sat.wb_status = 'waiting'
                AND sat.supplier_status IN ('new', 'confirm', 'complete')
                AND CEILING(EXTRACT(EPOCH FROM (NOW() - at.wb_created_at)) / 3600) <= 240
            GROUP BY
                a.account,
                a.local_vendor_code
        )
        SELECT
            ac.account,
            ac.local_vendor_code,
            COALESCE(hd."24-48", 0) AS "24-48",
            COALESCE(hd."48-72", 0) AS "48-72",
            COALESCE(hd."72-96", 0) AS "72-96",
            COALESCE(hd."96-120", 0) AS "96-120",
            COALESCE(hd."120-144", 0) AS "120-144",
            COALESCE(hd."144-168", 0) AS "144-168",
            COALESCE(hd."168-192", 0) AS "168-192",
            COALESCE(hd."192-216", 0) AS "192-216",
            COALESCE(hd."216-240", 0) AS "216-240"
        FROM
            all_combinations ac
        LEFT JOIN hourly_data hd ON ac.account = hd.account AND ac.local_vendor_code = hd.local_vendor_code;
        """
        result = await self.db.fetch(query)
        return result