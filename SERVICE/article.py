import asyncio

import aiohttp

from DATABASE.database import Database
from DATABASE.postgresql.repositories.article import ArticleTable
from infrastructure.API.rate_limiters.wb_limiter import global_wb_rate_limiter
from infrastructure.API.wildberries import CardsWBAPI
from logger import get_logger
from settings import get_wb_tokens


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
        data = None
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

            async with aiohttp.ClientSession(connector=connector, timeout=aiohttp.ClientTimeout(total=30)) as session:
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
                print(f"{account}: {len(cards)}")

            await self.update_article_in_gsheet(data)
            await self.update_articles_in_db(data)
        except Exception as e:
            logger.exception(f"Ошибка во время обновления данных карточек: {e}")
            raise

    async def update_articles_in_db(self, data):
        """Обновить данные article в БД."""
        pass

    async def update_article_in_gsheet(self, data):
        """Обновить данные карточек в google-таблице."""
        pass