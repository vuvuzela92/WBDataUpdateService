from DATABASE.postgresql.repositories.card_data import CardData
from DATABASE.database import Database


class CardDataService:
    async def get_card_data(self):
        async with Database() as connection:
            card_data = CardData(db=connection)
            card_data_db_result = await card_data.get_card_data()
            return card_data_db_result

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
