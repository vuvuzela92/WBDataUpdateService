import asyncio
import datetime
import time

import requests
import aiohttp

from logger import app_logger as logger


class Wildberries:
    """Base class"""
    pass


class MarketplaceWB:
    """Base class"""
    pass


class AssemblyTasksMarketplaceWB:
    """API складов маркетплейс"""

    def __init__(self, token, account=None):
        self.url = "https://marketplace-api.wildberries.ru/api/v3/orders"
        self.token = token
        self.account = account
        self.headers = {
            "Authorization": self.token,
            'Content-Type': 'application/json'
        }

    async def get_actually_info_by_assembly_tasks(self, date_from):
        dt = datetime.datetime.strptime(date_from, '%Y-%m-%d')
        timestamp = int(dt.timestamp())
        logger.info(f"timestamp : {timestamp}")
        next_params = 0
        params = {
            "limit": 1000,
            "next": 0,
            "dateFrom": timestamp
        }
        orders = []
        while True:
            for i in range(10):
                async with aiohttp.ClientSession() as session:
                    async with session.get(headers=self.headers, url=self.url, params=params) as response:
                        if response.status == 200:
                            response_json = await response.json()
                            next_params = response_json['next']
                            if next_params != 0:
                                orders.extend(response_json['orders'])
                            params['next'] = next_params
                            break

            if next_params == 0:
                break
        return {self.account: orders}

    async def get_status_assembly_task(self, orders: list):
        unique_orders_data = list(set(orders))
        url = self.url + "/status"
        orders_status = []
        batch_size = 1000  # Размер пакета
        for i in range(0, len(unique_orders_data), batch_size):
            batch = unique_orders_data[i:i + batch_size]
            json_schema = {
                "orders": batch
            }
            for _ in range(10):
                async with aiohttp.ClientSession() as session:
                    async with session.post(url=url, headers=self.headers, json=json_schema) as response:
                        if response.status == 200:
                            response_json = await response.json()
                            orders_status.extend(response_json['orders'])
                            break
                        logger.info(f"Status: {response.status} get_status_assembly_task")
        return orders_status


class SuppliesMarketplaceWB:
    """API складов маркетплейс"""

    pass


class BalancesMarketplaceWB:
    """API складов маркетплейс"""

    pass


class PassesMarketplaceWB:
    """API складов маркетплейс"""

    pass


class DeliveryByTheSellersMPWB:
    """API складов маркетплейс"""

    pass


class LeftoversMarketplace:
    def __init__(self, token):
        self.token = token
        self.url = "https://marketplace-api.wildberries.ru/api/v3/stocks/{}"
        self.headers = {
            "Authorization": self.token,
            'Content-Type': 'application/json'
        }

    def get_amount_from_warehouses(self, warehouse_id, barcodes, step=1000):
        url = self.url.format(f"{warehouse_id}")
        barcodes_quantity = []
        for start in range(0, len(barcodes), step):
            barcodes_part = barcodes[start: start + step]

            json_data = {
                "skus": barcodes_part
            }
            response = requests.post(url=url, headers=self.headers, json=json_data)

            stocks = response.json()["stocks"]
            if len(stocks) > 0:
                for stock in stocks:
                    barcodes_quantity.append(
                        {
                            "Баркод": stock["sku"],
                            "остаток": stock["amount"]
                        }
                    )
        return barcodes_quantity

    async def get_amount_from_warehouses_async(self, warehouse_id, barcodes, step=1000):
        url = self.url.format(f"{warehouse_id}")
        barcodes_quantity = []

        for start in range(0, len(barcodes), step):
            barcodes_part = barcodes[start: start + step]

            json_data = {
                "skus": barcodes_part
            }

            for i in range(10):
                try:
                    async with aiohttp.ClientSession() as session:
                        async with session.post(url=url, headers=self.headers, json=json_data) as response:
                            response_result = await response.json()

                            stocks = response_result["stocks"]
                            if len(stocks) > 0:
                                for stock in stocks:
                                    barcodes_quantity.append(
                                        {
                                            "Баркод": stock["sku"],
                                            "остаток": stock["amount"]
                                        })

                                break
                except aiohttp.ClientError as e:
                    logger.exception(f"Exception {e} sleep 36 sec")
                    await asyncio.sleep(36)

        return barcodes_quantity

    def edit_amount_from_warehouses(self, warehouse_id, edit_barcodes_list, step=1000):
        url = self.url.format(f"{warehouse_id}")
        for start in range(0, len(edit_barcodes_list), step):
            barcodes_part = edit_barcodes_list[start: start + step]
            logger.info(f"barcodes_part : {barcodes_part}")
            json_data = {
                "stocks": barcodes_part
            }
            response = requests.put(url=url, headers=self.headers, json=json_data)
            if response.status_code > 399:
                logger.info(f"Запрос на изменение остатков: {response.json()}")
            else:
                logger.info(f"Запрос на изменение остатков. Код: {response.status_code}")


class WarehouseMarketplaceWB:
    """API складов маркетплейс"""

    def __init__(self, token):
        self.token = token
        self.headers = {
            "Authorization": self.token,
            'Content-Type': 'application/json'
        }
        self.url = "https://marketplace-api.wildberries.ru/api/v3/warehouses"

    def get_account_warehouse(self, ):
        response = requests.get(url=self.url, headers=self.headers)
        if response.status_code > 400:
            try:
                for _ in range(10):
                    response = requests.get(url=self.url, headers=self.headers)
                    if response.status_code < 400:
                        time.sleep(60)
                        break

            except Exception as e:
                logger.exception(f"Error : {e}")

        return response.json()

    async def get_account_warehouse_async(self):
        for i in range(10):
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.get(url=self.url, headers=self.headers) as response:
                        response_result = await response.json()
                        return response_result
            except aiohttp.ClientError as e:
                logger.exception(f"Exception {e} sleep 36 sec")
                await asyncio.sleep(36)
