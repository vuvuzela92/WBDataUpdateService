import asyncio
import datetime
import aiohttp
from logger import app_logger as logger
from response import AsyncHttpClient, parse_json, HttpClient


class Analytics:
    pass


class AnalyticsNMReport:
    def __init__(self, token):
        self.token = token
        self.url = "https://seller-analytics-api.wildberries.ru/api/v2/nm-report/{}"
        self.headers = {
            "Authorization": self.token,
            'Content-Type': 'application/json'}
        self.async_client = AsyncHttpClient(retries=10, delay=63)

    async def get_return_goods_data(self, date_from, date_to):
        url = "https://seller-analytics-api.wildberries.ru/api/v1/analytics/goods-return"
        self.async_client.timeout = 250
        params = {"dateFrom": date_from, "dateTo": date_to}
        response = await self.async_client.get(url=url, headers=self.headers, params=params)
        return parse_json(response)

    async def get_last_days_revenue(self, nm_ids, begin_date, end_date, account=None):
        result_data = {}
        url = self.url.format("detail")
        page = 1
        is_next_page = True
        params = {
            "nmIDs": [
                *nm_ids
            ],
            "timezone": "Europe/Moscow",
            "period": {
                "begin": begin_date,
                "end": end_date
            },
            "orderBy": {
                "field": "ordersSumRub",
                "mode": "asc"
            },
            "page": page
        }
        while is_next_page:
            for i in range(10):
                try:
                    async with aiohttp.ClientSession() as session:
                        async with session.post(url=url, headers=self.headers, json=params, timeout=250) as response:
                            response_result = await response.json()
                            if response.status == 200:
                                for card in response_result['data']['cards']:
                                    selected_period = card["statistics"]["selectedPeriod"]
                                    date_obj = datetime.datetime.strptime(selected_period["begin"], "%Y-%m-%d %H:%M:%S")
                                    result_data.update({
                                        card["nmID"]: {
                                            "article_id": card["nmID"],
                                            "date": date_obj.strftime("%Y-%m-%d"),
                                            "orders_sum_rub": selected_period["ordersSumRub"],
                                            "orders_count": selected_period["ordersCount"],
                                            "open_card_count": selected_period["openCardCount"],
                                            "add_to_cart_count": selected_period["addToCartCount"],
                                            "buyouts_count": selected_period["buyoutsCount"],
                                            "buyouts_sum_rub": selected_period["buyoutsSumRub"],
                                            "cancel_count": selected_period["cancelCount"],
                                            "cancel_sum_rub": selected_period["cancelSumRub"],
                                        }}
                                    )
                                is_next_page = response_result["data"][
                                    "isNextPage"]  # если True - while будет продолжен
                                page += 1
                                logger.info(f"is_next_page : {is_next_page}")
                                logger.info(f"page : {page}")
                                break
                            if response.status in (400, 401) or i == 9:
                                logger.info(
                                    f"[ERROR]{account}|RESPONSE STATUS {response.status} response_result : {response_result}")
                                is_next_page = False
                                break
                            else:
                                logger.info(f"[ERROR]{account}|RESPONSE STATUS {response.status}, повторение : {i}")
                                await asyncio.sleep(63)
                except asyncio.TimeoutError:
                    # TODO
                    pass
        return result_data


class AnalyticsWarehouseLimits:
    def __init__(self, token):
        self.url = "https://seller-analytics-api.wildberries.ru/api/v1/warehouse_remains"
        self.headers = {
            "Authorization": token,
            'Content-Type': 'application/json'}
        self.sync_client = HttpClient(retries=10, delay=63)

    # def create_report(self):
    #     logger.info("create_report")
    #     """Создает и возвращает taskId для остатков по баркодам"""
    #     url = self.url
    #     params = {
    #         "groupByBarcode": True,
    #         "groupByNm": True
    #     }
    #     response = self.sync_client.get(url=url, headers=self.headers, params=params)
    #     response_json = parse_json(response)
    #     return response_json["data"]["taskId"]


    async def create_report(self):
        import requests

        logger.info("create_report")
        """Создает и возвращает taskId для остатков по баркодам"""
        url = self.url
        params = {
            "groupByBarcode": True,
            "groupByNm": True
        }
        for _ in range(10):
            try:
                response = requests.get(url=url, headers=self.headers, params=params)
                if response.status_code == 200:
                    result = response.json()["data"]["taskId"]
                    logger.info(f"taskId: {result}")
                    break

                logger.info(f"create_report {response.status_code} sleep 63 sec")
                await asyncio.sleep(63)

            except (requests.exceptions.ConnectionError, requests.exceptions.HTTPError) as e:
                logger.exception(f"create_report [ERROR] {e} sleep 63 sec")
                await asyncio.sleep(63)

        return result








    #
    # async def check_data_by_task_id(self, task_id):
    #     await asyncio.sleep(10)
    #     #TODO метод асинхронный а запрос синхронный
    #     url = f"https://seller-analytics-api.wildberries.ru/api/v1/warehouse_remains/tasks/{task_id}/download"
    #     response = self.sync_client.get(url=url, headers=self.headers, params=task_id)
    #     response_json = parse_json(response)
    #     return response_json if response_json else {}
    async def check_data_by_task_id(self, task_id):
        await asyncio.sleep(10)
        #TODO метод асинхронный а запрос синхронный
        url = f"https://seller-analytics-api.wildberries.ru/api/v1/warehouse_remains/tasks/{task_id}/download"
        result = {}
        for _ in range(10):
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.get(url=url, headers=self.headers, params=task_id) as response:
                        # response = requests.get(url=url, headers=self.headers, params=task_id)
                        # print(response.status_code)
                        response_json = await response.json()

                        logger.info(response.status)
                        if response.status == 200:
                            result = response_json
                            break
                        logger.info(f"{response.status} time sleep 36")
                        logger.info(response_json)
                        await asyncio.sleep(36)
            # except (requests.exceptions.ConnectionError, requests.exceptions.HTTPError) as e:
            except (aiohttp.ClientError, aiohttp.ClientConnectionError, aiohttp.ClientResponseError) as e:
                logger.exception(e)
                await asyncio.sleep(63)
            # except requests.exceptions.JSONDecodeError as e:
            except Exception as e:
                logger.exception(f"[ERROR] {e}")
                break
        return result

