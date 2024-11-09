from pprint import pprint

from aiohttp import ClientSession


class StatisticWB:
    def __init__(self, token, account):
        self.token = token
        self.account = account
        self.headers = {
            "Authorization": self.token,
            'Content-Type': 'application/json'

        }
        self.url = "https://statistics-api.wildberries.ru/api/v1/supplier/"

    async def get_sales_data(self, day, flag: int = 1):
        url = self.url + "sales"

        params = {
            "dateFrom": day,
            "flag": flag
        }

        async with ClientSession() as session:
            async with session.get(url=url, headers=self.headers, params=params) as response:
                response_result = await response.json()
                return response_result
