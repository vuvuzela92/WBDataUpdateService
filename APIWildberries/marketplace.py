import asyncio
import datetime
import time
from pprint import pprint

import requests
import aiohttp
from aiohttp import ClientSession

from logger import app_logger as logger
from response import AsyncHttpClient, parse_json, HttpClient


class Wildberries:
    """Base class"""
    pass


class MarketplaceWB:
    """Base class"""
    pass


class SupplyFulfillmentBySeller:
    def __init__(self, token, account=None):
        self.url = "https://marketplace-api.wildberries.ru/api/v3/supplies/"
        self.token = token
        self.account = account
        self.headers = {
            "Authorization": self.token,
            'Content-Type': 'application/json'}
        self.async_client = AsyncHttpClient(retries=10, delay=63)

    async def get_supply_data(self, supply_id):
        # url = self.url + supply_id
        # response = await self.async_client.get(url=url, headers=self.headers)
        # response_json = parse_json(response)
        #
        # return response_json
        url = self.url + supply_id
        while True:
            async with ClientSession() as session:
                async with session.get(headers=self.headers, url= url) as response:
                    response_status = response.status
                    if response_status== 200:
                        response_result = await response.json()
                        return response_result
                    if response_status == 429:
                        print("time sleep 63")
                        await asyncio.sleep(63)
                    else:
                        return None




class AssemblyTasksMarketplaceWB:
    """API складов маркетплейс"""

    def __init__(self, token, account=None):
        self.url = "https://marketplace-api.wildberries.ru/api/v3/orders"
        self.token = token
        self.account = account
        self.headers = {
            "Authorization": self.token,
            'Content-Type': 'application/json'}
        self.async_client = AsyncHttpClient(retries=10, delay=63)

    async def get_actually_info_by_assembly_tasks(self, date_from):
        dt = datetime.datetime.strptime(date_from, '%Y-%m-%d')
        timestamp = int(dt.timestamp())
        logger.info(f"timestamp : {timestamp}")
        next_params = 0
        params = {"limit": 1000, "next": 0, "dateFrom": timestamp}
        orders = []
        while True:
            response = await self.async_client.get(headers=self.headers, url=self.url, params=params)
            response_json = parse_json(response)
            next_params = response_json['next']
            if next_params != 0:
                orders.extend(response_json['orders'])
            params['next'] = next_params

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
            json_schema = {"orders": batch}
            response = await self.async_client.post(url=url, headers=self.headers, json=json_schema)
            response_json = parse_json(response)
            orders_status.extend(response_json['orders'])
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
            'Content-Type': 'application/json'}
        self.async_client = AsyncHttpClient(retries=10, delay=63)
        self.sync_client = HttpClient(delay=63)

    def get_amount_from_warehouses(self, warehouse_id, barcodes, step=1000):
        url = self.url.format(f"{warehouse_id}")
        barcodes_quantity = []
        for start in range(0, len(barcodes), step):
            barcodes_part = barcodes[start: start + step]
            json_data = {"skus": barcodes_part}
            response = self.sync_client.post(url=url, headers=self.headers, json=json_data)
            response_json = parse_json(response)
            stocks = response_json["stocks"]
            for stock in stocks:
                barcodes_quantity.append({"Баркод": stock["sku"], "остаток": stock["amount"]})
        return barcodes_quantity

    async def get_amount_from_warehouses_async(self, warehouse_id, barcodes, step=1000):
        url = self.url.format(f"{warehouse_id}")
        barcodes_quantity = []

        for start in range(0, len(barcodes), step):
            barcodes_part = barcodes[start: start + step]
            json_data = {"skus": barcodes_part}
            response = await self.async_client.post(url=url, headers=self.headers, json=json_data)
            response_result = parse_json(response)
            stocks = response_result["stocks"]
            for stock in stocks:
                barcodes_quantity.append({"Баркод": stock["sku"], "остаток": stock["amount"]})
        return barcodes_quantity

    def edit_amount_from_warehouses(self, warehouse_id, edit_barcodes_list, step=1000):
        url = self.url.format(f"{warehouse_id}")
        for start in range(0, len(edit_barcodes_list), step):
            barcodes_part = edit_barcodes_list[start: start + step]
            logger.info(f"barcodes_part : {barcodes_part}")
            json_data = {"stocks": barcodes_part}
            response = self.sync_client.put(url=url, headers=self.headers, json=json_data)
            if response.status_code > 399:
                logger.info(f"Запрос на изменение остатков: {response.json()}")
            else:
                logger.info(f"Запрос на изменение остатков. Код: {response.status_code}")


class WarehouseMarketplaceWB:
    """API складов маркетплейс"""

    def __init__(self, token):
        self.token = token
        self.headers = {"Authorization": self.token, 'Content-Type': 'application/json'}
        self.url = "https://marketplace-api.wildberries.ru/api/v3/warehouses"
        self.sync_client = HttpClient(retries=10, delay=60)
        self.async_client = AsyncHttpClient(retries=10, delay=36)

    def get_account_warehouse(self, ):
        response = self.sync_client.get(url=self.url, headers=self.headers)
        return parse_json(response)

    async def get_account_warehouse_async(self):
        response = await self.async_client.get(url=self.url, headers=self.headers)
        return parse_json(response)
