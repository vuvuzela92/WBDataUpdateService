import asyncio
from logger import app_logger as logger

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

        for i in range(10):
            async with ClientSession() as session:
                async with session.get(url=url, headers=self.headers, params=params) as response:
                    response_result = await response.json()
                    if response.status == 429:
                        logger.info(f"response status code {response.status}  sleep 60 sec")

                        await asyncio.sleep(60)
                        continue
                    if response.status == 200:
                        return response_result
                    if response.status == 401:
                        logger.info(f"response status code {response.status}, response_result : {response_result}")
                        return {}
