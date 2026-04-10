import asyncio
import time
from collections import defaultdict

import aiohttp
import asyncpg

from logger import app_logger as logger
from infrastructure.API.rate_limiters.wb_limiter import global_wb_rate_limiter
from infrastructure.API.wildberries.content.cards import CardsWBAPI
from infrastructure.API.wildberries.content.schemes.card import Card
from settings import get_wb_tokens
from DATABASE.database import Database
from DATABASE.postgresql.repositories.products_data import ProducsDataRepository


class WBCardsGroupsManager:
    __global_lock: asyncio.Lock | None
    __tokens: dict[str, str] | None = None

    @classmethod
    async def execute(cls):
        """
        Выполнить склейку карточек товаров на всех кабинетах WB.
        """
        async with cls._get_global_lock():
            logger.info("Старт объединения карточек на всех кабинетах...")
            start_time = time.perf_counter()

            try:
                logger.debug("Получение токенов...")
                cls.__tokens = await get_wb_tokens()
                logger.debug(f"Загрузка аккаунтов в rate_limiter...")
                accounts = cls._get_all_accounts()
                global_wb_rate_limiter.set_active_accounts(accounts)
                logger.debug(f"Старт основного метода по объединению карточек...")
                ...
            except Exception as e:
                logger.exception(f"Необработанное исключение во время объединения карточек по всем кабинетам: {e}")
            finally:
                cls.__tokens = None
                end_time = time.perf_counter()
                elapsed = end_time - start_time

                hours, rem = divmod(elapsed, 3600)
                minutes, seconds = divmod(rem, 60)

                if hours:
                    time_str = f"{int(hours)} ч {int(minutes)} мин {seconds:.2f} сек"
                elif minutes:
                    time_str = f"{int(minutes)} мин {seconds:.2f} сек"
                else:
                    time_str = f"{seconds:.2f} сек"

                logger.info("Обновление состояния карточек со всех кабинетов завершено.")
                logger.info(f"Время выполнения: {time_str}")

    @classmethod
    async def _join_cards(cls):
        pass

    @staticmethod
    async def get_current_card_groups_by_account(cards: list[Card]):
        imtd_groups: dict[int, set[int]] = defaultdict(set)

    @staticmethod
    async def get_active_cards_by_products(db_conn: asyncpg.Connection, product_ids: list[str]) -> dict[str, set]:
        """
        Получить активные карточки по аккаунтам для товаров.
        """
        logger.info(f"Получаем активные карточки для группы товаров: {product_ids=}")
        query = """
            SELECT
                account_name,
                product_id,
                active_nm_id,
                active_rating
            FROM mv_wb_product_health_analytics
            WHERE product_id = ANY($1);
        """

        rows = await db_conn.fetch(query, product_ids)

        account_active_card_map = defaultdict(set)

        for row in rows:
            nm_id = row["active_nm_id"]
            account = row["account_name"]
            rating = row.get["active_rating"]

            if nm_id is None:
                continue

            if rating is not None and rating < 4.5:
                continue

            account_active_card_map[account].add(nm_id)

        return account_active_card_map

    @staticmethod
    async def get_product_groups(cls) -> dict[int, list[str]]:
        """
        Получить группы товаров для склейки карточек.
        """
        logger.info("Загрузка групп товаров для объединения карточек...")
        all_products = None
        
        async with Database() as db:
            repo = ProducsDataRepository(db)
            all_products = await repo.get_list()

        grouped_products = defaultdict(list)

        for item in all_products:
            grouped_products[item.wb_group_id].append(item.product_id)
        
        return grouped_products

    @classmethod
    def _get_global_lock(cls):
        """
        Получить глобальный блокировщик для ограничения выполнения.
        """
        if not cls.__global_lock:
            cls.__global_lock = asyncio.Lock()
        
        return cls.__global_lock

    @classmethod
    def _get_all_accounts(cls) -> list:
        """
        Получить названия всех личных кабинетов на WB.
        """
        if not cls.__tokens:
            raise ValueError(f"Не найдены токены аккаунтов WB.")

        return sorted(cls.__tokens.keys())

    @classmethod
    async def _get_wb_token(cls, account: str) -> str:
        """
        Получить токен ВБ-аккаунта.
        """
        logger.debug(f"Получение токена... {account=}")
        if not cls._tokens:
            raise ValueError(f"Не найдены токены аккаунтов WB.")

        try:
            token = cls.__tokens.get(account.capitalize()) or cls.__tokens.get(account.upper())
            if not token:
                raise KeyError

            return token
        except KeyError:
            message = f"Не найден токен для акканта: {account=}"
            logger.error(message)
            raise KeyError(message)

    @staticmethod
    async def _get_all_cards_from_wb_account(
            session: aiohttp.ClientSession,
            account: str
    ) -> list[Card]:
        """
        Получить все карточки с аккаунта.
        """
        logger.info(f"Получение всех карточек с аккаунта {account}...")
        wb_client = CardsWBAPI(session=session, account_name=account)
        return await wb_client.get_all_cards()
