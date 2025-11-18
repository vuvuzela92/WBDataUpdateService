import asyncio

from APIWildberries.content import ListOfCardsContent
from DATABASE.postgresql.repositories.card_data import CardData
from DATABASE.database import Database
from googlesheet import PCGoogleSheet
from settings import get_wb_tokens, Setting


class CardDataService:
    async def get_card_data(self):
        async with Database() as connection:
            card_data = CardData(db=connection)
            card_data_db_result = await card_data.get_card_data()
            return card_data_db_result

    async def get_trash_cards(self):
        tokens = await get_wb_tokens()
        all_card_data = {}
        tasks = []
        for account, token in tokens.items():
            wb_api_card_data = ListOfCardsContent(token=token)
            task = asyncio.create_task(wb_api_card_data.get_all_list_of_cards_async(trash=True, account=account))
            tasks.append(task)

        gather_result = await asyncio.gather(*tasks)

        for res in gather_result:
            all_card_data.update(res)
        print(len(all_card_data))
        articles = list(all_card_data.keys())
        print(articles)
        gs_connect = PCGoogleSheet(
            spreadsheet=Setting().UNIT_SPREADSHEET,
            sheet=Setting().UNIT_SHEET,
            creds_json=Setting().CREEDS_FILE_NAME)

        gs_connect.mark_deleted_products(article_list=articles)
    async def get_price_discount_data(self):
        async with Database() as connection:
            card_data = CardData(db=connection)
            card_data_db_result = await card_data.get_card_data()
            price_discount_data = {}

            for card_data in card_data_db_result:
                article = card_data['article_id']
                price = card_data['price']
                discount = card_data['discount']
                price_discount_data[article] = {"Цена на WB без скидки": price, "Скидка %": discount}

        return price_discount_data
