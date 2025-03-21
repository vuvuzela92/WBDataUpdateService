from logger import app_logger as logger
from response import AsyncHttpClient, parse_json


class PricesAndDiscounts:
    """API Цены и товары"""
    pass


class ListOfGoodsPricesAndDiscounts:
    """API Список товаров """

    def __init__(self, token, limit: int = 1, offset: int = 0):
        self.limit = limit
        self.offset = offset
        self.token = token
        self.url = "https://discounts-prices-api.wildberries.ru/api/v2/list/goods/{}"
        self.post_url = "https://discounts-prices-api.wildberries.ru/api/v2/upload/task"

        self.headers = {
            "Authorization": self.token,
            'Content-Type': 'application/json'}
        self.async_client = AsyncHttpClient(retries=10, delay=63)

    async def get_log_for_nm_ids_async(self, filter_nm_ids, account=None) -> dict:
        """Получение цен и скидок по совпадению с nmID"""
        url = self.url.format("filter")
        nm_ids = [*filter_nm_ids]
        nm_ids_list = {}
        offset = 0
        limit = 1000
        while True:
            params = {"limit": limit, "offset": offset, "account": account}
            response = await self.async_client.get(url=url, headers=self.headers, params=params)
            response_result = parse_json(response)
            if "data" in response_result:
                if response_result['data'] is not None:
                    for card in response_result["data"]["listGoods"]:
                        if card["nmID"] in nm_ids:
                            nm_ids_list[card["nmID"]] = {
                                "price": card["sizes"][0]["price"],
                                "discount": card["discount"]
                            }
                            nm_ids.remove(card["nmID"])
            logger.info("Дошел до условия прерывания бесконечного цикла")
            logger.info(f"offset {offset}")
            if len(nm_ids) == 0 or "data" not in response_result or response_result['data'] is None or \
                    response_result["data"]["listGoods"] is None or len(response_result["data"]["listGoods"]) == 0:
                logger.info("прерывание бесконечного цикла")
                # для того что бы прервать бесконечный цикл
                break
            else:  # пагинация
                offset += limit
        if len(nm_ids) != 0:
            logger.info(f"в запросе просмотра цен есть невалидные артикулы -> {account}: {nm_ids}")
        return nm_ids_list

    async def get_all_log_for_nm_ids_async(self, account=None) -> dict:
        """Получение цен и скидок по совпадению с nmID"""
        url = self.url.format("filter")
        nm_ids_list = {}
        logger.info("В функции get_log_for_nm_ids")
        offset = 0
        limit = 1000
        while True:
            params = {"limit": limit, "offset": offset, }
            response = await self.async_client.get(url=url, headers=self.headers, params=params)
            response_result = parse_json(response)
            if "data" in response_result:
                if response_result['data'] is not None:
                    for card in response_result["data"]["listGoods"]:
                        nm_ids_list[card["nmID"]] = {
                            "price": card["sizes"][0]["price"],
                            "discount": card["discount"]
                        }
            logger.info("Дошел до условия прерывания бесконечного цикла")
            logger.info(f"offset: {offset}")
            if "data" not in response_result or response_result['data'] is None or \
                    response_result["data"]["listGoods"] is None or len(response_result["data"]["listGoods"]) == 0:
                logger.info("прерывание бесконечного цикла")
                # для того что бы прервать бесконечный цикл
                break
            else:  # пагинация
                offset += limit
        return nm_ids_list

# def add_new_price_and_discount(self, data: list, step=1000):
#     url = self.post_url
#     for start in range(0, len(data), step):
#         butch_data = data[start: start + step]
#         for _ in range(10):
#             try:
#                 response = requests.post(url=url, headers=self.headers, json={"data": butch_data})
#                 print("Артикулы на изменение цены:", butch_data)
#                 print("price and discount edit result:", response.json())
#                 time.sleep(2)
#                 if (response.status_code in (200, 208) or response.json()['errorText'] in
#                         ("Task already exists", "No goods for process")):
#                     break
#
#             except (Exception, requests.exceptions.ConnectionError, requests.exceptions.HTTPError) as e:
#                 print(e)
#                 time.sleep(63)
