from DATABASE.database import Database
from DATABASE.postgresql.repositories.article import ArticleTable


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
