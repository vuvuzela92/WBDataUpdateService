import asyncio
import datetime
import aiohttp
import loguru
import pydantic

from DATABASE.postgresql.models.banned_products import BannedProductsResponse
from logger import app_logger as logger
from response import AsyncHttpClient, parse_json, HttpClient


class AnalyticsWB:
    def __init__(self, token: str):
        self._url = "https://seller-analytics-api.wildberries.ru/"
        self._headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",

        }
        self._timeout = 25

    async def ping(self) -> int:
        """проверка токена на доступы к этой группе эндпоинтов"""
        url = f"{self._url}ping"
        async with aiohttp.ClientSession() as session:
            async with session.get(url, headers=self._headers) as resp:
                return resp.status

    async def get_banned_products(self) -> BannedProductsResponse | None:
        """Получить массив заблокированных товаров, если есть и провалидировать"""
        url = f"{self._url}api/v1/analytics/banned-products/blocked"
        async with aiohttp.ClientSession() as session:
            async with session.get(
                url,
                headers=self._headers,
                params={
                    "sort": "nmId",
                    "order": "desc",
                },
                timeout=self._timeout
            ) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    try:
                        return BannedProductsResponse(**data)
                    except pydantic.ValidationError:
                        return None
                loguru.logger.warning({
                    "url": self._url,
                    "status_code": resp.status,
                    "reason": resp.reason,
                })

                return None


class AnalyticsNMReport:
    def __init__(self, token, account= None):
        self.token = token
        self.url = "https://seller-analytics-api.wildberries.ru/api/v2/nm-report/{}"
        self.headers = {
            "Authorization": self.token,
            'Content-Type': 'application/json'}
        self.async_client = AsyncHttpClient(retries=10, delay=63)
        self.account = account
    async def get_return_goods_data(self, date_from, date_to):
        url = "https://seller-analytics-api.wildberries.ru/api/v1/analytics/goods-return"
        self.async_client.timeout = 250
        params = {"dateFrom": date_from, "dateTo": date_to}
        response = await self.async_client.get(url=url, headers=self.headers, params=params)
        return {self.account :parse_json(response)}

    async def get_last_days_revenue_old(self, nm_ids, begin_date, end_date, account=None):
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
                            if response.status == 200:
                                response_result = await response.json()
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
                                response_result = await response.json()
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

    @staticmethod
    def parse_and_format(date_str):
        # Парсим даты и форматируем обратно

        try:
            # Пробуем разные форматы
            formats = ["%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d"]
            for fmt in formats:
                try:
                    dt = datetime.datetime.strptime(date_str, fmt)
                    result = dt.strftime("%Y-%m-%d")
                    if fmt != "%Y-%m-%d":  # Логируем только если был изменен формат
                        logger.info(f"Форматирована дата: {date_str} -> {result}")
                    return result
                except ValueError:
                    continue
        except Exception:
            pass
        return date_str  # Возвращаем как есть, если не удалось распарсить

    async def get_last_days_revenue(self, nm_ids, begin_date, end_date, account=None):
        """V2"""
        result_data = {}
        begin_date = self.parse_and_format(begin_date)
        end_date = self.parse_and_format(end_date)
        url = "https://seller-analytics-api.wildberries.ru/api/analytics/v3/sales-funnel/products"
        for i_butch in range(0, len(nm_ids), 1000):
            batch_nm_ids = nm_ids[i_butch:i_butch + 1000]
            params ={
                  "selectedPeriod": {
                    "start": begin_date,
                    "end": end_date
                  },
                "nmIds": batch_nm_ids,
                  "skipDeletedNm": False,
                  "limit": 1000,
                  "offset": 0
                }
            for i in range(10):

                try:
                    async with aiohttp.ClientSession() as session:
                        async with session.post(url=url, headers=self.headers, json=params, timeout=250) as response:
                            if response.status == 200:
                                response_result = await response.json()
                                for card in response_result['data']['products']:
                                    selected_period = card["statistic"]["selected"]
                                    date_obj = datetime.datetime.strptime(selected_period["period"]["start"], "%Y-%m-%d")
                                    result_data.update({
                                        card["product"]["nmId"]: {
                                            "article_id": card["product"]["nmId"],
                                            "date": date_obj.strftime("%Y-%m-%d"),
                                            "orders_sum_rub": selected_period["orderSum"],
                                            "orders_count": selected_period["orderCount"],
                                            "open_card_count": selected_period["openCount"],
                                            "add_to_cart_count": selected_period["cartCount"],
                                            "buyouts_count": selected_period["buyoutCount"],
                                            "buyouts_sum_rub": selected_period["buyoutSum"],
                                            "cancel_count": selected_period["cancelCount"],
                                            "cancel_sum_rub": selected_period["cancelSum"],
                                        }}
                                    )
                                    logger.info(f"i_butch : {i_butch}, len nm_ids:{len(nm_ids)}")

                                break
                            if response.status in (400, 401) or i == 9:
                                response_result = await response.json()
                                logger.info(
                                    f"[ERROR]{account}|RESPONSE STATUS {response.status} response_result : {response_result}")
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
        # TODO: Синхронный запрос в WB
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
                    return result

                logger.info(f"create_report {response.status_code} sleep 63 sec")
                await asyncio.sleep(63)

            except (requests.exceptions.ConnectionError, requests.exceptions.HTTPError) as e:
                logger.error(f"create_report [ERROR] {e} sleep 63 sec")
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
        url = f"https://seller-analytics-api.wildberries.ru/api/v1/warehouse_remains/tasks/{task_id}/download"
        result = {}
        for _ in range(10):
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.get(url=url, headers=self.headers, params=task_id) as response:
                        response_json = await response.json()

                        logger.info(response.status)
                        if response.status == 200:
                            result = response_json
                            break
                        logger.info(f"{response.status} time sleep 36")
                        logger.info(response_json)
                        await asyncio.sleep(36)
            except (aiohttp.ClientError, aiohttp.ClientConnectionError, aiohttp.ClientResponseError) as e:
                logger.error(e)
                await asyncio.sleep(36)
            # except requests.exceptions.JSONDecodeError as e:
            except Exception as e:
                logger.exception(f"[ERROR] {e}")
                break
        return result
