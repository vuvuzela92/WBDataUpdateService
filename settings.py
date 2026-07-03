import json
from dataclasses import dataclass
from dotenv import load_dotenv
import os

load_dotenv()


async def get_wb_tokens() -> dict:
    with open(settings.TOKENS_FILE_NAME, "r", encoding='utf-8') as file:
        tokens = json.load(file)
    return {acc.capitalize(): token for acc, token in tokens.items()}


@dataclass
class Setting:
    SHEET: str = os.getenv("SHEET")
    SPREADSHEET: str = os.getenv("SPREADSHEET")
    CREEDS_FILE_NAME: str = os.getenv("CREEDS_FILE_NAME")
    TOKENS_FILE_NAME: str = os.getenv("TOKENS_FILE_NAME")
    ORDERS_SHEET: str = os.getenv("ORDERS_SHEET")
    UNIT_SHEET: str = os.getenv("UNIT_SHEET")
    UNIT_SPREADSHEET: str = os.getenv("UNIT_SPREADSHEET")
    SOPOST_SHEET: str = os.getenv("SOPOST_SHEET")
    BUYOUTS_COUNT_SHEET: str = os.getenv("BUYOUTS_COUNT_SHEET")
    PC_NEW_SPREADSHEET: str = os.getenv("PC_NEW_SPREADSHEET")
    PC_NEW_SHEET: str = os.getenv("PC_NEW_SHEET")
    HANGING_SPREADSHEET: str = os.getenv("HANGING_SPREADSHEET")
    ASSEMBLY_TASK_SHEET: str = os.getenv("ASSEMBLY_TASK_SHEET")
    PC_NEW_SPREADSHEET2: str = os.getenv("PC_NEW_SPREADSHEET2")
    UNIT_ORDERS_COUNT_SHEET: str = os.getenv("UNIT_ORDERS_COUNT_SHEET")
    RATING_URL: str = os.getenv("RATING_URL")
    RATING_BATCH_SIZE: int = int(os.getenv("RATING_BATCH_SIZE", "0"))
    ASSEMBLY_TASKS_TEST_SHEET: str = os.getenv("ASSEMBLY_TASKS_TEST_SHEET")
    ASSEMBLY_TASKS_TEST_SPREADSHEET: str = os.getenv("ASSEMBLY_TASKS_TEST_SPREADSHEET")
    WAREHOUSE_INFO_LIST: str = os.getenv("WAREHOUSE_INFO_LIST")
    FBS_REAL_STOCKS_QTY_SHEET: str = os.getenv("FBS_REAL_STOCKS_QTY_SHEET")
    TELEGRAM_TOKEN: str = os.getenv("TELEGRAM_TOKEN")
    TELEGRAM_CHAT_ID: str = os.getenv("TELEGRAM_CHAT_ID")
    SCHEDULER_API_KEY: str = os.getenv("SCHEDULER_API_KEY")
    STARVECTOR_APP_IP_ADDRESS: str = os.getenv("STARVECTOR_APP_IP_ADDRESS")
    STARVECTOR_APP_PORT: int = os.getenv("STARVECTOR_APP_PORT")
    VAD_SPREADSHEET: str = os.getenv("VAD_SPREADSHEET")
    PROCUREMENT_PRODUCTS_SHEET: str = os.getenv("PROCUREMENT_PRODUCTS_SHEET")

class DBConfig:
    DB_USER: str = os.getenv('DB_USER')
    DB_PASSWORD: str = os.getenv('DB_PASSWORD')
    DB_NAME: str = os.getenv('DB_NAME')
    DB_HOST: str = os.getenv('DB_HOST')
    DB_PORT: int = os.getenv('DB_PORT')
    APP_NAME_FOR_DB: str = os.getenv('APP_NAME_FOR_DB', 'WBDataUpdateService')


DATABASE = DBConfig()
settings = Setting()
