import asyncpg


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
                SELECT task_id, article_id, vendor_code, date, supply_id, order_uid, rid
                FROM assembly_task
                WHERE FALSE;
                '''
                await self.db.execute(create_temp_table_query)

                # Step 2: Insert data into the temporary table
                # columns = ['task_id', 'article_id', 'vendor_code', 'date', 'supply_id', 'order_uid', 'rid']
                # records = [[record[col] for col in columns] for record in data]
                await self.db.copy_records_to_table('temp_assembly_task', records=data)

                # Step 3: Insert into assembly_task from temp_assembly_task where article_id exists in article
                insert_query = '''
                INSERT INTO assembly_task (task_id, article_id, vendor_code, date, supply_id, order_uid, rid)
                SELECT task_id, article_id, vendor_code, date, supply_id, order_uid, rid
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
                print("Invalid article_id's:", invalid_article_ids_list)

                # Step 5: Drop the temporary table
                drop_temp_table_query = '''
                DROP TABLE temp_assembly_task;
                '''
                await self.db.execute(drop_temp_table_query)

            except asyncpg.exceptions.PostgresError as e:
                print(f'Ошибка при вставке данных: {e}')
                raise  # Re-raise the exception to handle the rollback