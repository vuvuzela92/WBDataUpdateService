import asyncio

import aiohttp

from DATABASE.database import Database
from DATABASE.postgresql.repositories.article import ArticleTable
from googlesheet import PCGoogleSheet, safe_batch_update
from infrastructure.API.rate_limiters.wb_limiter import global_wb_rate_limiter
from infrastructure.API.wildberries import CardsWBAPI
from logger import get_logger
from settings import get_wb_tokens, Setting
from utils import process_local_vendor_code, column_index_to_letter


logger = get_logger()


class ArticleService:
    async def get_nm_ids_by_account(self, account, db):
        """Возвращает список артикулов с ключом аккаунта"""
        async with db.acquire() as connection:
            article_data = ArticleTable(db=connection)
            result = await article_data.get_account_articles(account=account)
        return result

    async def get_articles_by_account(self) -> dict:
        async with Database() as connection:
            article_data = ArticleTable(db=connection)
            result = await article_data.get_accounts_and_articles()

        dict_data = {}
        for res in result:
            account = res['account']
            nm_id = res['nm_id']
            if account not in dict_data:
                dict_data[account] = []
            dict_data[account].append(nm_id)
        return dict_data

    async def update_articles(self):
        """Обновить данные карточек товаров в БД и google-таблице."""
        data = {}
        tokens = await get_wb_tokens()
        account_cards = {}
        try:
            global_wb_rate_limiter.set_active_accounts(list(tokens.keys()))
            connector = aiohttp.TCPConnector(
                limit=100,
                ssl=True,
                keepalive_timeout=30,
                force_close=False
            )

            async with aiohttp.ClientSession(
                connector=connector,
                timeout=aiohttp.ClientTimeout(total=30)
            ) as session:
                clients: list[CardsWBAPI] = []

                for account in tokens.keys():
                    clients.append(CardsWBAPI(
                        session=session,
                        account_name=account,
                    ))

                tasks = [asyncio.create_task(client.get_all_cards()) for client in clients]
                result = await asyncio.gather(*tasks)

                for account, cards in zip(tokens.keys(), result):
                    account_cards[account] = cards

            for account, cards in account_cards.items():
                account_name = account.upper()

                for card in cards:
                    local_vendor_code = process_local_vendor_code(card.vendor_code)
                    data[card.nm_id] = {
                        "account": account_name,
                        "vendor_code": card.vendor_code,
                        "local_vendor_code": local_vendor_code,
                    }

            await self.update_article_in_gsheet(data)
            await self.update_articles_in_db(data)
        except Exception as e:
            logger.exception(f"Ошибка во время обновления данных карточек: {e}")
            raise

    async def update_articles_in_db(self, data):
        """Обновить данные article в БД."""
        if not data:
            logger.info("Нет данных для обновления таблицы article.")
            return

        records = [
            (nm_id, item["account"], item["local_vendor_code"], item["vendor_code"])
            for nm_id, item in data.items()
        ]

        async with Database() as connection:
            async with connection.acquire() as db:
                article_table = ArticleTable(db=db)
                await article_table.update_article_data(data=records)

    async def update_article_in_gsheet(self, data):
        """Обновить данные карточек в google-таблице."""
        if not data:
            logger.info("Нет данных для обновления google-таблицы.")
            return

        gs_connect = PCGoogleSheet(
            spreadsheet=Setting().UNIT_SPREADSHEET,
            sheet=Setting().UNIT_SHEET,
            creds_json=Setting().CREEDS_FILE_NAME,
        )

        all_values = gs_connect.sheet.get_all_values()

        if not all_values:
            logger.info("Нет данных в гугл-таблице для обновления.")
            return

        headers = all_values[0]

        try:
            article_idx = headers.index("Артикул")
            account_idx = headers.index("ЛК")
        except ValueError as e:
            logger.error(f"Ошибка во время получения столбцов: {e}")
            return

        updates = []
        account_col_letter = column_index_to_letter(account_idx + 1)

        for row_idx, row in enumerate(all_values[1:], start=2):
            if article_idx >= len(row):
                continue

            nm_id_raw = str(row[article_idx]).strip()

            if not nm_id_raw.isdigit():
                continue

            nm_id = int(nm_id_raw)

            if nm_id not in data:
                continue

            account_value = data[nm_id]["account"]
            current_value = row[account_idx] if account_idx < len(row) else ""

            if current_value == account_value:
                continue

            updates.append({
                "range": f"{account_col_letter}{row_idx}",
                "values": [[account_value]],
            })

        if not updates:
            logger.info("Нет строк в таблице, которые необходимо обновить.")
            return

        safe_batch_update(
            sheet=gs_connect.sheet,
            updates=updates,
            chunk_size=1000,
            max_retries=5,
        )
        logger.info(f"Обновлено {len(updates)} строк в google-таблице.")
