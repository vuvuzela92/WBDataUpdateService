"""
Standalone скрипт джобы add_data_from_table_by_buyouts.

Логика:
  1. Сдвигает заголовки в GS (если нужно)
  2. Очищает ячейки в листе Продажи
  3. Переносит данные из MAIN → ПРОДАЖИ (update_columns_in_purchase_calculation)
  4. Добавляет данные по продажам за вчера из WB API в БД
  5. Рассчитывает чистую прибыль и сохраняет в БД
  6. Обновляет строки в GS

Запуск:
    python scripts/add_data_from_table_by_buyouts.py
"""

import asyncio
import asyncpg
import datetime
import inspect
import json
import os
import time
from contextlib import asynccontextmanager
from functools import wraps
from typing import Any, Dict, List, Optional

import aiohttp
import gspread
import pandas as pd
import requests
from dotenv import load_dotenv
from gspread import Client, service_account
from loguru import logger as loguru_logger

load_dotenv()

# ---------------------------------------------------------------------------
# Logger
# ---------------------------------------------------------------------------

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
LOG_DIR = os.path.join(BASE_DIR, "logging")
os.makedirs(LOG_DIR, exist_ok=True)

app_logger = loguru_logger


# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------

async def get_wb_tokens() -> dict:
    tokens_file = os.getenv("TOKENS_FILE_NAME")
    with open(tokens_file, "r", encoding="utf-8") as f:
        return json.load(f)


class Setting:
    SHEET: str = os.getenv("SHEET")
    SPREADSHEET: str = os.getenv("SPREADSHEET")
    CREEDS_FILE_NAME: str = os.getenv("CREEDS_FILE_NAME")
    TOKENS_FILE_NAME: str = os.getenv("TOKENS_FILE_NAME")
    ORDERS_SHEET: str = os.getenv("ORDERS_SHEET")
    UNIT_SHEET: str = os.getenv("UNIT_SHEET")
    UNIT_SPREADSHEET: str = os.getenv("UNIT_SPREADSHEET")


class DBConfig:
    DB_USER: str = os.getenv("DB_USER")
    DB_PASSWORD: str = os.getenv("DB_PASSWORD")
    DB_NAME: str = os.getenv("DB_NAME")
    DB_HOST: str = os.getenv("DB_HOST")
    DB_PORT: int = os.getenv("DB_PORT")


DATABASE = DBConfig()

# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------

class Database:
    def __init__(
        self,
        user=DATABASE.DB_USER,
        password=DATABASE.DB_PASSWORD,
        database=DATABASE.DB_NAME,
        host=DATABASE.DB_HOST,
        port=DATABASE.DB_PORT,
    ):
        self._user = user
        self._password = password
        self._database = database
        self._host = host
        self._port = port
        self._pool = None
        self._max_size = 15
        self._min_size = 5

    async def connect(self):
        self._pool = await asyncpg.create_pool(
            user=self._user,
            password=self._password,
            database=self._database,
            host=self._host,
            port=self._port,
            max_size=self._max_size,
            min_size=self._min_size,
        )

    async def close(self):
        if self._pool:
            await self._pool.close()

    async def __aenter__(self):
        await self.connect()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.close()

    @asynccontextmanager
    async def acquire(self):
        if not self._pool:
            raise RuntimeError("Database pool is not initialized")
        async with self._pool.acquire() as connection:
            yield connection

    async def fetch(self, query, *args):
        async with self.acquire() as connection:
            return await connection.fetch(query, *args)

    async def fetchrow(self, query, *args):
        async with self.acquire() as connection:
            return await connection.fetchrow(query, *args)

    async def execute(self, query, *args):
        async with self.acquire() as connection:
            return await connection.execute(query, *args)

    async def executemany(self, query, args):
        async with self.acquire() as connection:
            return await connection.executemany(query, args)

    @asynccontextmanager
    async def transaction(self):
        async with self.acquire() as connection:
            async with connection.transaction():
                yield

    async def copy_records_to_table(self, table_name, records):
        async with self.acquire() as connection:
            await connection.copy_records_to_table(table_name, records=records)


# ---------------------------------------------------------------------------
# HTTP client
# ---------------------------------------------------------------------------

def parse_json(response_text: str) -> dict:
    try:
        return json.loads(response_text)
    except json.JSONDecodeError as e:
        raise ValueError(f"Ошибка парсинга JSON: {e}") from e


class AsyncHttpClient:
    def __init__(self, timeout: int = 120, retries: int = 1, delay: int = 0):
        self.timeout = timeout
        self.retries = retries
        self.delay = delay

    async def _make_request(self, method: str, url: str, **kwargs) -> Optional[str]:
        for attempt in range(self.retries):
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.request(method, url, timeout=self.timeout, **kwargs) as response:
                        response.raise_for_status()
                        return await response.text()
            except (aiohttp.ClientError, aiohttp.ClientConnectionError) as e:
                app_logger.warning(f"Попытка {attempt + 1}: Ошибка во время {method} {url} - {e}")
                await asyncio.sleep(self.delay)
        return None

    async def request(self, method, url, params=None, json=None, data=None, headers=None):
        return await self._make_request(method, url, params=params, json=json, data=data, headers=headers)

    async def get(self, url, params=None, headers=None):
        return await self.request("GET", url, params=params, headers=headers)


# ---------------------------------------------------------------------------
# WB API — Statistics
# ---------------------------------------------------------------------------

class StatisticWB:
    def __init__(self, token, account):
        self.token = token
        self.account = account
        self.headers = {"Authorization": self.token, "Content-Type": "application/json"}
        self.url = "https://statistics-api.wildberries.ru/api/v1/supplier/"
        self.async_client = AsyncHttpClient(retries=10, delay=60)

    async def get_sales_data(self, day, flag: int = 1):
        url = self.url + "sales"
        params = {"dateFrom": day, "flag": flag}
        response = await self.async_client.get(url=url, headers=self.headers, params=params)
        result = parse_json(response)
        return result if result else {}


# ---------------------------------------------------------------------------
# DB Repositories
# ---------------------------------------------------------------------------

class SalesTable:
    def __init__(self, db):
        self.db = db

    async def get_group_data(self, day):
        day_format = datetime.datetime.strptime(day, "%Y-%m-%d").date()
        app_logger.info(f"day_format : {day_format}")
        query = """
            SELECT article_id, sum(price_with_disc) as sum_pwd, count(article_id) as count_sales, "date"
                FROM sales
                WHERE sale_id LIKE 'S%' AND "date" = $1
            GROUP BY article_id, "date"
            ORDER BY sum_pwd asc;
        """
        return await self.db.fetch(query, day_format)

    async def add_data(self, data):
        async with self.db.transaction():
            insert_data = []
            for item in data:
                insert_data.append((
                    datetime.datetime.strptime(item["date"].split("T")[0], "%Y-%m-%d").date(),
                    datetime.datetime.strptime(item["date"], "%Y-%m-%dT%H:%M:%S"),
                    datetime.datetime.strptime(item["lastChangeDate"], "%Y-%m-%dT%H:%M:%S"),
                    item["warehouseName"], item["warehouseType"], item["countryName"],
                    item["oblastOkrugName"], item["regionName"], item["supplierArticle"], item["nmId"],
                    item["barcode"], item["category"], item["subject"], item["brand"], item["techSize"],
                    item["incomeID"], item["isSupply"], item["isRealization"], item["totalPrice"],
                    item["discountPercent"], item["spp"], item["paymentSaleAmount"], item["forPay"],
                    item["finishedPrice"], item["priceWithDisc"], item["saleID"], item["sticker"],
                    item["gNumber"], item["srid"],
                ))
            query = """
            INSERT INTO sales (
                date, date_from, last_change_date, warehouse_name, warehouse_type, country_name,
                oblast_okrug_name, region_name, supplier_article, article_id, barcode, category,
                subject, brand, tech_size, income_id, is_supply, is_realization, total_price,
                discount_percent, spp, payment_sale_amount, for_pay, finished_price,
                price_with_disc, sale_id, sticker, g_number, srid)
            SELECT
                $1::DATE, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15,
                $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29
            WHERE EXISTS (SELECT 1 FROM article WHERE nm_id = $10);
            """
            try:
                await self.db.executemany(query, insert_data)
            except asyncpg.exceptions.UniqueViolationError as e:
                app_logger.error(f"Unique violation error: {e}")


class NetProfitFromSalesTable:
    def __init__(self, db):
        self.db = db

    async def get_latest_30_days(self, days=30):
        query = """
        WITH latest_dates AS (
            SELECT DISTINCT date
            FROM net_profit_from_sales
            ORDER BY date DESC
            LIMIT $1
        )
        SELECT article_id, date, result_net_profit, sum_by_sales
        FROM net_profit_from_sales
        WHERE date IN (SELECT date FROM latest_dates);
        """
        return await self.db.fetch(query, days)

    async def add_data(self, data):
        query = """
        INSERT INTO net_profit_from_sales (
            article_id, date, count_by_sales, sum_by_sales,
            percent_by_conditions, tax, cost_in_purchase, result_net_profit
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        ON CONFLICT (date, article_id) DO UPDATE SET
            count_by_sales = EXCLUDED.count_by_sales,
            sum_by_sales = EXCLUDED.sum_by_sales,
            percent_by_conditions = EXCLUDED.percent_by_conditions,
            tax = EXCLUDED.tax,
            cost_in_purchase = EXCLUDED.cost_in_purchase,
            result_net_profit = EXCLUDED.result_net_profit;
        """
        batch_size = 1000
        for i in range(0, len(data), batch_size):
            batch = data[i : i + batch_size]
            await self.db.executemany(
                query,
                [
                    (
                        item["article_id"],
                        datetime.datetime.strptime(item["date"], "%Y-%m-%d").date(),
                        item["count_by_sales"],
                        item["sum_by_sales"],
                        item["percent_by_conditions"],
                        item["tax"],
                        item["cost_in_purchase"],
                        item["result_net_profit"],
                    )
                    for item in batch
                ],
            )


# ---------------------------------------------------------------------------
# Utility
# ---------------------------------------------------------------------------

def column_index_to_letter(index):
    letter = ""
    while index > 0:
        index -= 1
        letter = chr((index % 26) + 65) + letter
        index //= 26
    return letter


async def net_profit_calculation(sheet_data, db_data):
    result_data = []
    for article, data in db_data.items():
        if article in sheet_data:
            n = data["sum_pwd"] - (data["sum_pwd"] / 100 * sheet_data[article]["percent"])
            result_np = (
                n
                - (n / 100 * sheet_data[article]["tax"])
                - (sheet_data[article]["cost_price"] * data["sales_count"])
            )
            result_data.append({
                "article_id": article,
                "date": str(data["date"]),
                "count_by_sales": data["sales_count"],
                "sum_by_sales": data["sum_pwd"],
                "percent_by_conditions": sheet_data[article]["percent"],
                "tax": sheet_data[article]["tax"],
                "cost_in_purchase": sheet_data[article]["cost_price"],
                "result_net_profit": result_np,
            })
    return result_data


# ---------------------------------------------------------------------------
# Google Sheets helpers
# ---------------------------------------------------------------------------

def safe_batch_update(
    sheet: gspread.Worksheet,
    updates: List[Dict[str, Any]],
    chunk_size: int = 3000,
    max_retries: int = 5,
) -> None:
    total_updates = len(updates)
    if total_updates == 0:
        app_logger.info("Нет обновлений для выполнения")
        return

    total_chunks = (total_updates + chunk_size - 1) // chunk_size
    app_logger.info(f"Начинаем обновление: {total_updates} ячеек, {total_chunks} chunks")

    for chunk_index in range(0, total_updates, chunk_size):
        chunk = updates[chunk_index : chunk_index + chunk_size]
        chunk_number = chunk_index // chunk_size + 1

        for attempt in range(max_retries):
            try:
                sheet.batch_update(chunk)
                app_logger.info(
                    f"Успешно обновлен chunk {chunk_number}/{total_chunks} "
                    f"({len(chunk)} ячеек, всего {min(chunk_index + chunk_size, total_updates)}/{total_updates})"
                )
                break
            except gspread.exceptions.APIError as e:
                if "503" in str(e) and attempt < max_retries - 1:
                    wait_time = 2 ** attempt
                    app_logger.warning(
                        f"Ошибка 503 в chunk {chunk_number}, попытка {attempt + 1}/{max_retries}, жду {wait_time} сек"
                    )
                    time.sleep(wait_time)
                else:
                    app_logger.error(f"Не удалось обновить chunk {chunk_number} после {max_retries} попыток: {e}")
                    raise e
        else:
            raise Exception(f"Failed to update chunk {chunk_number} after {max_retries} attempts")

    app_logger.info(f"Все обновления завершены успешно: {total_updates} ячеек")


def retry_on_quota_exceeded(max_retries=10, delay=60):
    def decorator(func):
        def wrapper(*args, **kwargs):
            retries = 0
            while retries < max_retries:
                try:
                    return func(*args, **kwargs)
                except gspread.exceptions.APIError as e:
                    app_logger.warning(f"Error: {e} | time sleep {delay} sec [retry decorator]")
                    time.sleep(delay)
                    retries += 1
            raise Exception("Не удалось выполнить операцию после нескольких попыток.")
        return wrapper
    return decorator


def retry_on_quota_exceeded_async(max_retries=10, delay=60):
    def decorator(func):
        async def async_wrapper(*args, **kwargs):
            retries = 0
            while retries < max_retries:
                try:
                    return await func(*args, **kwargs)
                except gspread.exceptions.APIError as e:
                    app_logger.warning(f"Error: {e} | Async sleep {delay} sec [retry decorator]")
                    await asyncio.sleep(delay)
                    retries += 1
            raise Exception("Не удалось выполнить операцию после нескольких попыток.")
        return async_wrapper
    return decorator


# ---------------------------------------------------------------------------
# PCGoogleSheet
# ---------------------------------------------------------------------------

class PCGoogleSheet:
    def __init__(self, spreadsheet: str, sheet: str, creds_json="creds.json"):
        self.creds_json = creds_json
        self.spreadsheet = spreadsheet
        self.client = self.client_init_json()
        self.sheet = self.connect_to_sheet(sheet)

    def client_init_json(self) -> Client:
        return service_account(filename=self.creds_json)

    def connect_to_sheet(self, sheet: str):
        for _ in range(10):
            try:
                spreadsheet = self.client.open(self.spreadsheet)
                return spreadsheet.worksheet(sheet)
            except (gspread.exceptions.APIError, requests.exceptions.ConnectionError) as e:
                app_logger.warning(f"Error: {e} | Time sleep: 60 sec")
                time.sleep(60)
        raise Exception("Не удалось подключиться к Google Sheets после 10 попыток.")

    @retry_on_quota_exceeded()
    def check_last_day_header_from_table(self, header):
        headers = self.sheet.row_values(1)
        if header not in headers:
            app_logger.info(f"заголовка {header} нет в таблице")
            return True
        else:
            app_logger.info(f"Заголовок {header} уже есть в таблице")
            return False

    def shift_orders_header(self, day):
        all_values = self.sheet.get_all_values()
        all_formulas = self.sheet.get_all_values(value_render_option="FORMULA")
        app_logger.info("смещает столбцы листа ПРОДАЖИ в таблице 'Условный расчет' (столбцы = ЧП по дням)")

        df_values = pd.DataFrame(all_values[1:], columns=all_values[0])
        df_formulas = pd.DataFrame(all_formulas[1:], columns=all_values[0])

        formulas_to_preserve = df_formulas.iloc[:, 59:].values

        header_values = df_values.columns[29:59].tolist()
        shifted_header_values = header_values[:29]
        shifted_header_values.insert(0, day)

        df_values.columns = df_values.columns[:29].tolist() + shifted_header_values + df_values.columns[59:].tolist()
        df_formulas.columns = df_values.columns

        df_values.iloc[:, 30:59] = df_values.iloc[:, 29:58].values
        df_values.iloc[:, 29] = ""

        df_formulas.iloc[:, 30:59] = df_formulas.iloc[:, 29:58].values
        df_formulas.iloc[:, 29] = ""
        df_formulas.iloc[:, 59:] = formulas_to_preserve

        updated_values = [df_values.columns.tolist()] + df_values.values.tolist()
        updated_formulas = [df_formulas.columns.tolist()] + df_formulas.values.tolist()

        self.sheet.update("A1", updated_values, value_input_option="USER_ENTERED")
        self.sheet.update("A1", updated_formulas, value_input_option="USER_ENTERED")

    def shift_revenue_columns_to_the_left(self, last_day):
        all_values = self.sheet.get_all_values()
        all_formulas = self.sheet.get_all_values(value_render_option="FORMULA")

        df_values = pd.DataFrame(all_values[1:], columns=all_values[0])
        df_formulas = pd.DataFrame(all_formulas[1:], columns=all_values[0])

        formulas_to_preserve = df_formulas.iloc[:, 25:].values

        header_values = df_values.columns[19:25].tolist()
        shifted_header_values = header_values[1:]
        shifted_header_values.append(last_day)

        df_values.columns = df_values.columns[:19].tolist() + shifted_header_values + df_values.columns[25:].tolist()
        df_formulas.columns = df_values.columns

        df_values.iloc[:, 19:24] = df_values.iloc[:, 20:25].values

        df_formulas.iloc[:, 19:24] = df_formulas.iloc[:, 20:25].values
        df_formulas.iloc[:, 24] = ""
        df_formulas.iloc[:, 25:] = formulas_to_preserve

        updated_values = [df_values.columns.tolist()] + df_values.values.tolist()
        updated_formulas = [df_formulas.columns.tolist()] + df_formulas.values.tolist()

        self.sheet.update("A1", updated_values, value_input_option="USER_ENTERED")
        self.sheet.update("A1", updated_formulas, value_input_option="USER_ENTERED")

    async def clean_rows_save_formulas(self):
        def col_letter_to_index(col):
            index = 0
            for char in col:
                index = index * 26 + (ord(char.upper()) - ord("A") + 1)
            return index

        START_COLUMN = "S"
        END_COLUMN = "BG"
        START_ROW = 2

        start_col_index = col_letter_to_index(START_COLUMN)
        col_values = self.sheet.col_values(start_col_index)
        last_row = len(col_values)

        start_cell = f"{START_COLUMN}{START_ROW}"
        end_cell = f"{END_COLUMN}{last_row}"
        range_to_clear = f"{start_cell}:{end_cell}"

        num_rows = last_row - START_ROW + 1
        num_cols = col_letter_to_index(END_COLUMN) - col_letter_to_index(START_COLUMN) + 1
        empty_values = [[""] * num_cols for _ in range(num_rows)]

        try:
            self.sheet.update(range_to_clear, empty_values)
        except gspread.exceptions.APIError as e:
            app_logger.error(f"Error : {e}")
            if "Rate Limit Exceeded" in str(e):
                await asyncio.sleep(60)
                self.sheet.update(range_to_clear, empty_values)
            else:
                raise e

        app_logger.info(f"Values in range {START_COLUMN}{START_ROW}:{END_COLUMN}{last_row} have been cleared.")

    async def get_cost_price_by_articles(self):
        raw_data = self.sheet.get_all_values()
        headers = raw_data[0]

        article_idx = headers.index("Артикул")
        cost_idx = headers.index("Стоимость в закупке (руб.)")
        percent_idx = 15  # P
        tax_idx = 17  # R

        tax_value = int(headers[tax_idx])

        result = {}
        for row in raw_data[1:]:
            article = row[article_idx]
            cost = row[cost_idx]
            percent_str = row[percent_idx]

            if not article or not article.strip() or article.lower() in ["нет в продаже", "не можем продавать"]:
                continue

            try:
                clean_cost = cost.replace("\xa0", "").replace(" ", "")
                cost_price = int(float(clean_cost)) if clean_cost else 0

                if isinstance(percent_str, str):
                    percent_str = percent_str.replace(",", ".").replace("%", "")
                    percent_value = float(percent_str)
                else:
                    percent_value = float(percent_str)

                result[int(article.strip())] = {
                    "cost_price": cost_price,
                    "percent": percent_value,
                    "tax": tax_value,
                }
            except (ValueError, AttributeError) as e:
                app_logger.info(f"Ошибка обработки строки {row}: {e}")
                continue

        return result

    @retry_on_quota_exceeded_async()
    async def update_revenue_rows(self, data_json, table_id="Артикул", batch_update=False):
        data = self.sheet.get_all_records(expected_headers=[])
        df = pd.DataFrame(data)

        json_df = pd.DataFrame.from_dict(data_json, orient="index")
        json_df = json_df.astype(object).where(pd.notnull(json_df), None)

        for index, row in json_df.iterrows():
            matching_rows = df[df[table_id] == index].index
            for idx in matching_rows:
                for column in row.index:
                    if column in df.columns and (pd.isna(df.at[idx, column]) or df.at[idx, column] == ""):
                        df.at[idx, column] = row[column]

        updates = []
        headers = df.columns.tolist()
        for index, row in json_df.iterrows():
            matching_rows = df[df[table_id] == index].index
            for idx in matching_rows:
                row_number = idx + 2
                for column in row.index:
                    if column in headers:
                        column_index = headers.index(column) + 1
                        column_letter = column_index_to_letter(column_index)
                        updates.append({"range": f"{column_letter}{row_number}", "values": [[row[column]]]})

        if batch_update:
            self.sheet.batch_update(updates)
            app_logger.info(f"Актуализированы данные по '{table_id}'")
            return None

        safe_batch_update(sheet=self.sheet, updates=updates, chunk_size=1000, max_retries=5)
        app_logger.info(f"Актуализированы данные по '{table_id}'")
        return None


# ---------------------------------------------------------------------------
# update_columns_in_purchase_calculation
# Внимание: использует захардкоженные имена таблиц ("UNIT 2.0 (tested)", "Условный расчет")
# и файл creds.json напрямую.
# ---------------------------------------------------------------------------

def update_columns_in_purchase_calculation(worksheet_name="Продажи"):
    gc = gspread.service_account(filename="creds.json")

    table_from = gc.open("UNIT 2.0 (tested)")
    table_to = gc.open("Условный расчет")

    sheet_from = table_from.worksheet("MAIN (tested)").get_all_values()
    sheet_to = table_to.worksheet(worksheet_name)

    sheet_from_df = pd.DataFrame(sheet_from[1:], columns=sheet_from[0])

    sheet_from_before = sheet_from_df.iloc[:, :3]
    sheet_from_before_data = [sheet_from_before.columns.values.tolist()] + sheet_from_before.values.tolist()
    sheet_to.update(sheet_from_before_data, "A:C", value_input_option="USER_ENTERED")

    sheet_from_after = sheet_from_df.iloc[:, 4:11]
    sheet_from_after_data = [sheet_from_after.columns.values.tolist()] + sheet_from_after.values.tolist()
    sheet_to.update(sheet_from_after_data, "E:K", value_input_option="USER_ENTERED")


# ---------------------------------------------------------------------------
# Services
# ---------------------------------------------------------------------------

class SalesService:
    async def get_sales_data_wb(self, account, token, day):
        client = StatisticWB(token=token, account=account)
        return await client.get_sales_data(day)

    async def add_sales_data_in_db(self, data, db):
        sales = SalesTable(db=db)
        await sales.add_data(data=data)

    async def add_all_data_in_db(self, db, day):
        tokens = await get_wb_tokens()
        tasks = [
            asyncio.create_task(self.get_sales_data_wb(account=account, token=token, day=day))
            for account, token in tokens.items()
        ]
        results = await asyncio.gather(*tasks)
        for sales_data in results:
            if len(sales_data) > 0:
                await self.add_sales_data_in_db(sales_data, db=db)

    async def get_sales_data_by_db(self, db, day):
        sales_table = SalesTable(db=db)
        result = await sales_table.get_group_data(day=day)

        edit_result = {}
        for data in result:
            edit_result[data["article_id"]] = {
                "article_id": data["article_id"],
                "sum_pwd": int(data["sum_pwd"]),
                "sales_count": data["count_sales"],
                "date": data["date"],
            }
        return edit_result


class NetProfitFromSalesService:
    async def get_net_profit_from_sales_data_by_db_latest_days(self, db, days=30):
        net_profit_from_sales = NetProfitFromSalesTable(db=db)
        db_result = await net_profit_from_sales.get_latest_30_days(days=days)

        from_table_result = {}
        for res in db_result:
            date_ymd = res["date"].strftime(format="%d-%m-%Y")
            date_md = res["date"].strftime("%d.%m")
            if res["article_id"] not in from_table_result:
                from_table_result[res["article_id"]] = {}
            from_table_result[res["article_id"]][date_ymd] = int(res["sum_by_sales"])
            from_table_result[res["article_id"]][date_md] = int(res["result_net_profit"])
        return from_table_result

    async def add_net_profit_sales_data_in_db(self, data, db):
        nps_table = NetProfitFromSalesTable(db=db)
        await nps_table.add_data(data)


# ---------------------------------------------------------------------------
# Job
# ---------------------------------------------------------------------------

async def add_data_from_table_by_buyouts():
    sales_service = SalesService()
    net_profit_from_sales = NetProfitFromSalesService()
    setting = Setting()
    gs_service = PCGoogleSheet(
        spreadsheet=setting.SPREADSHEET,
        sheet=setting.SHEET,
        creds_json=setting.CREEDS_FILE_NAME,
    )

    yesterday = datetime.datetime.today() - datetime.timedelta(days=1)
    yesterday_format_from_resp = yesterday.strftime(format="%Y-%m-%d")
    yesterday_format_from_header_dmy = yesterday.strftime(format="%d-%m-%Y")
    yesterday_header_format_dm = yesterday.strftime("%d.%m")

    if gs_service.check_last_day_header_from_table(yesterday_header_format_dm):
        gs_service.shift_orders_header(day=yesterday_header_format_dm)
        app_logger.info(f"Добавлен новый заголовок: {yesterday_header_format_dm}")

    if gs_service.check_last_day_header_from_table(yesterday_format_from_header_dmy):
        gs_service.shift_revenue_columns_to_the_left(last_day=yesterday_format_from_header_dmy)
        app_logger.info(f"Добавлен новый заголовок: {yesterday_format_from_header_dmy}")

    try:
        await gs_service.clean_rows_save_formulas()
        app_logger.info("Ячейки в листе Продажи очищены")
    except Exception as e:
        app_logger.error(f"Попытка очистки ячеек в листе Продажи. Неотслеживаемая ошибка: {e}")

    app_logger.info("Актуализируем данные по артикулам из листа MAIN в лист ПРОДАЖИ")

    # перенос данных с main в продажи
    update_columns_in_purchase_calculation()

    # актуализация данных в бд с апи вб по sales
    async with Database() as connection:
        # добавляем данные за вчерашний день в бд
        await sales_service.add_all_data_in_db(db=connection, day=yesterday_format_from_resp)

        # получаем данные с таблицы по себесу налогу и проценту по условиям
        sheet_data = await gs_service.get_cost_price_by_articles()
        # данные по продажам за вчерашний день
        database_data = await sales_service.get_sales_data_by_db(db=connection, day=yesterday_format_from_resp)

        # сводим данные с бд получаем значение ЧП определяем по дням
        result_data = await net_profit_calculation(db_data=database_data, sheet_data=sheet_data)
        await net_profit_from_sales.add_net_profit_sales_data_in_db(db=connection, data=result_data)

        # получаем данные с таблицы net_profit_from_sales за последние 30 дней
        result = await net_profit_from_sales.get_net_profit_from_sales_data_by_db_latest_days(db=connection)

    await gs_service.update_revenue_rows(result, batch_update=True)


if __name__ == "__main__":
    asyncio.run(add_data_from_table_by_buyouts())
