import asyncpg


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

    async def get_count_status_data_by_wild(self):
        query = """
            select a.local_vendor_code,
        COUNT(*) AS total_rows,
        COUNT(CASE
                  WHEN wb_status IN ('canceled', 'canceled_by_client', 'declined_by_client', 'defect')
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
                print("Invalid assembly_task_id's:", invalid_article_ids_list)

                # Step 5: Drop the temporary table
                drop_temp_table_query = '''
                DROP TABLE temp_assembly_task_status;
                '''
                await self.db.execute(drop_temp_table_query)

            except asyncpg.exceptions.PostgresError as e:
                print(f'Ошибка при вставке данных: {e}')
                raise  # Re-raise the exception to handle the rollback
