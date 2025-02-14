from DATABASE.postgresql.repositories.card_data import CardData
from DATABASE.database import Database


class CardDataService:

    async def get_card_data(self):
        async with Database() as connection:
            card_data = CardData(db=connection)
            card_data_db_result = await card_data.get_card_data()
            return card_data_db_result
    # async def update_card_data(self, wb_cards_data: dict):
    #     data_to_update = []
    #     for article, card_data in wb_cards_data.items():
    #         data_to_update.append(
    #             (article, card_data['barcode'], card_data['commission_wb'], card_data['discount'], card_data['height'], card_data['length'],
    #              card_data['logistic_from_wb_wh_to_opp'], card_data['photo_link'], card_data['price'], card_data['subject_name'], card_data['width'])
    #         )
    #
    #     async with Database() as connection:
    #         async with connection.transaction:

    # card_data = CardData(db=connection)
    # card_data_db_result = await card_data.update_card_data(data=data_to_update)
