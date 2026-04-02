from logger import app_logger as logger
from response import AsyncHttpClient, parse_json


class StatisticWB:
    def __init__(self, token, account):
        self.token = token
        self.account = account
        self.headers = {
            "Authorization": self.token,
            'Content-Type': 'application/json'}
        self.url = "https://statistics-api.wildberries.ru/api/v1/supplier/"
        self.async_client = AsyncHttpClient(retries=10, delay=60)

    async def get_sales_data(self, day, flag: int = 1):
        url = self.url + "sales"
        params = {"dateFrom": day, "flag": flag}
        response = await self.async_client.get(url=url, headers=self.headers, params=params)
        if response is None:
            logger.error(f"Аккаунт {self.account}: нет ответа от WB API (возможно 401 или все ретраи исчерпаны)")
            return []
        try:
            response_result = parse_json(response)
            return response_result if response_result else []
        except ValueError as e:
            logger.error(f"Аккаунт {self.account}: ошибка парсинга ответа — {e}")
            return []

    async def get_product_incomes_data(self,day):
        url = self.url + "incomes"
        params = {"dateFrom": day}
        response = await self.async_client.get(url=url, headers=self.headers, params=params)
        response_result = parse_json(response)
        return response_result if response_result else {}