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


LOWER_LIMIT_ACCEPTABLE_RATING = 4.3


class WBCardsGroupsManager:
    """
    Класс для управления склейками краточек на WB.
    """

    __global_lock: asyncio.Lock | None = None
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
                await cls._main_process()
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

                logger.info("Объединение карточек на всех кабинетах завершено.")
                logger.info(f"Время выполнения: {time_str}")

    @classmethod
    async def _main_process(cls):
        active_cards = await cls._get_new_groups_active_cards_by_accounts()
        account_tasks = []
        account_with_data = []

        async with aiohttp.ClientSession() as session:
            for account in cls._get_all_accounts():
                account_data = active_cards.get(account.capitalize())

                if not account_data:
                    logger.warning(f"Для аккаунта {account} нет данных для слияния.")
                    continue

                account_with_data.append(account)
                account_tasks.append(asyncio.create_task(
                    cls._process_account(
                        session=session,
                        account=account,
                        active_cards_groups=account_data,
                    )
                ))

            results = await asyncio.gather(*account_tasks, return_exceptions=True)
        
        for acc, res in zip(account_with_data, results):
            if isinstance(res, Exception):
                logger.exception(f"Ошибка во время выполнения. Аккаунт: '{acc}': {res}")
                continue

            logger.info(f"Аккаунт '{acc}': Склейка карточек завершена.") 

    @classmethod
    async def _process_account(
        cls,
        session: aiohttp.ClientSession,
        account: str,
        active_cards_groups: list[set[int]],
    ):
        current_cards_groups = await cls._get_current_card_groups_by_account(
            session=session,
            account=account,
        )
        groups_to_join, cards_to_split = cls._form_new_card_groups_for_account(
            active_card_groups=active_cards_groups,
            current_cards_groups=current_cards_groups,
            account=account,
        )

        await cls._split_cards_on_account(
            session=session,
            account=account,
            nm_ids=cards_to_split,
        )
        await cls._join_cards_on_account(
            session=session,
            account=account,
            data=groups_to_join,
        )

        check_attempt = 3
        for i in range(check_attempt):
            current_cards_groups = await cls._get_current_card_groups_by_account(
                session=session,
                account=account,
            )

            groups_to_join, cards_to_split = cls._form_new_card_groups_for_account(
                active_card_groups=active_cards_groups,
                current_cards_groups=current_cards_groups,
                account=account,
            )

            if not groups_to_join and not cards_to_split:
                logger.info(f"Группы карточек аккаунта '{account=}' обновлены.")
                break
            
            logger.debug(f"Группы карточек аккаунта '{account=}' не обновлены. Попытка: {i + 1}")
            if i < check_attempt - 1:
                await asyncio.sleep(30)


    @staticmethod
    async def _join_cards_on_account(
        session: aiohttp.ClientSession,
        account: str,
        data: dict[int, set[int]],
    ):
        """
        Объединить карточки в ЛК WB.
        """
        logger.info(f"Начинаем объединение карточек аккаунта: {account}...")
        wb_client = CardsWBAPI(
            session=session,
            account_name=account,
        )

        for imt_id, nm_ids in data.items():
            try:
                await wb_client.join_cards(
                    imt_id=imt_id,
                    nm_ids=list(nm_ids),
                )
            except Exception as e:
                logger.error(f"Ошибка во время объединения карточек: {account=}:{nm_ids:} | {e}")

        logger.info(f"Объединение карточек аккаунта: {account} завершено.")

    @staticmethod
    async def _split_cards_on_account(
        session: aiohttp.ClientSession,
        account: str,
        nm_ids: set[int],
    ):
        """
        Отделить карточки в ЛК WB.
        """
        logger.info(f"Начинаем разделение карточек аккаунта: {account}...")
        wb_client = CardsWBAPI(
            session=session,
            account_name=account,
        )

        for nm_id in nm_ids:
            try:
                logger.debug(f"Отсоединяем карточку: [{account}:{nm_id}]")
                await wb_client.split_card(nm_id)
            except Exception as e:
                not_combined_message = "All cards are in the same group"

                if not_combined_message in str(e):
                    logger.warning(f"{wb_client.account_name}: {nm_id} не объеденена в группу с другими карточками.")
                else:
                    raise

        logger.info(f"Разделение карточек аккаунта: {account} завершено.")

    @staticmethod
    def _form_new_card_groups_for_account(
        active_card_groups: list[set[int]],
        current_cards_groups: dict[int, set[int]],
        account: str,
    ) -> tuple[dict[int, set[int]], set[int]]:
        """
        Сформировать новые группы карточек для аккаунта.

        Args:
            - active_card_groups: список групп активных карточек товаров, запланированных к объединению
            - current_cards_groups: словарь групп карточек товаров, актуальных на данный момент

        Returns:
            tuple[dict[int, set[int]], set[int]]
            - new_cards_groups: словарь с id группы и новым составом
            - cards_for_split: карточки, которым нужно присвоить уникальный imt_id

        """
        logger.debug(f"Формируем данные для склейки карточек. {account=}...")
        card_to_current_group: dict[int, int] = {
            nm_id: imt_id for imt_id, nm_ids in current_cards_groups.items() for nm_id in nm_ids
        }

        new_cards_groups: dict[int, set[int]] = defaultdict(set)
        cards_for_split: set[int] = set()
        processed_card: set[int] = set()
        

        for desired_group in active_card_groups:
            # выбираем основную карточку в будущей группе
            lead = next(iter(desired_group))
            # получаем текущий id группы для основной карточки
            target_gid = card_to_current_group.get(lead)

            if target_gid is None:
                logger.error(f"KeyError: Не найден imt_id для карточки. {account=}:nm_id={lead}")
            # текущий состав объединенных карточек для группы основной карточки
            current_cards = current_cards_groups[target_gid]
            to_add = desired_group - current_cards
            to_remove = current_cards - desired_group

            if to_add:
                # если есть карточки на объединение в группу
                new_cards_groups[target_gid] = desired_group

            # карточки на удаление из группы
            cards_for_split.update(to_remove)

            # фиксируем карточки, которые прошли обработку
            processed_card.update(desired_group)
            processed_card.update(to_remove)

        # проверяем, есть ли группы карточек на данный момент, которые не встречались при обработке 
        for current_cards in current_cards_groups.values():
            leftovers = current_cards - processed_card

            # если карточки не встречались и их больше одной в группе, то добавляем на разделение
            if leftovers and len(current_cards) > 1:
                cards_for_split.update(leftovers)

        # контрольно удаляем из списка на разделение карточки, которые есть на формирование новых объединенных списков
        for new_group in new_cards_groups.values():
            cards_for_split -= new_group

        return new_cards_groups, cards_for_split

    @classmethod
    async def _get_new_groups_active_cards_by_accounts(cls) -> dict[str, list[set[int]]]:
        """
        Получить по группам товаров группы активных карточек, сгруппированных по аккаунтам.
        """
        logger.debug(f"Получаем желаемы группы карточек для всех аккаунтов...")
        product_groups = await cls._get_product_groups()
        accounts_groups: dict[str, list[set[int]]] = defaultdict(list)

        async with Database() as db:
            async with db.acquire() as conn:
                for products in product_groups.values():
                    active_cards_by_accounts = await cls._get_active_cards_by_products(
                        db_conn=conn,
                        product_ids=products,
                    )
                    for acc, nm_ids in active_cards_by_accounts.items():
                        accounts_groups[acc.capitalize()].append(nm_ids)

        return accounts_groups

    @classmethod
    async def _get_current_card_groups_by_account(cls, session: aiohttp.ClientSession, account: str) -> dict[int, set[int]]:
        """
        Получить текущие группы карточек для аккаунта.
        """
        logger.debug(f"Получить группы карточек на WB в данный момент. {account=}...")
        imt_groups: dict[int, set[int]] = defaultdict(set)

        all_exists_cards = await cls._get_all_cards_from_wb_account(
            session=session,
            account=account
        )

        for card in all_exists_cards:
            imt_groups[card.imt_id].add(card.nm_id)

        return imt_groups

    @staticmethod
    async def _get_active_cards_by_products(db_conn: asyncpg.Connection, product_ids: list[str]) -> dict[str, set[int]]:
        """
        Получить активные карточки по аккаунтам для товаров.
        """
        logger.debug(f"Получаем активные карточки для группы товаров: {product_ids=}")
        query = f"""
            WITH filtered_products_data AS (
                SELECT
                    pd.product_id,
                    pd.wb_subject_id,
                    pd.wb_group_id
                FROM products_data pd 
                WHERE pd.product_id = ANY($1)
                AND pd.wb_subject_id IS NOT NULL AND pd.wb_group_id IS NOT NULL
            ), active_cards AS (
                SELECT
                    a.nm_id,
                    a.account,
                    ROW_NUMBER() OVER (PARTITION BY fpd.product_id, a.account ORDER BY cd.rating DESC, a.nm_id) AS rn
                FROM filtered_products_data fpd
                JOIN article a ON fpd.product_id = a.local_vendor_code
                JOIN card_data cd ON a.nm_id = cd.article_id AND cd.subject_id = fpd.wb_subject_id AND (
                    cd.rating IS NULL OR cd.rating = 0.0 OR cd.rating >= {LOWER_LIMIT_ACCEPTABLE_RATING}
                ) AND cd.price IS NOT NULL AND cd.price > 0
                JOIN (
                    SELECT 
                        csq.article_id,
                        SUM(csq.quantity) AS quantity
                    FROM current_stocks_quantity csq
                    GROUP BY csq.article_id
                    HAVING SUM(csq.quantity) > 0
                ) s ON s.article_id = a.nm_id
                JOIN wb_media wm ON wm.article_id = a.nm_id AND wm.media_type = 'photo'
                LEFT JOIN card_status cs ON cs.nm_id = a.nm_id
	            WHERE cs.status IS NULL OR cs.status IN ('active', 'new')
            )
            SELECT nm_id, account
            FROM active_cards ac
            WHERE ac.rn = 1
            ORDER BY account;
        """

        rows = await db_conn.fetch(query, product_ids)

        account_active_card_map = defaultdict(set)

        for row in rows:
            nm_id = row["nm_id"]
            account = row["account"]
            account_active_card_map[account].add(nm_id)

        return account_active_card_map

    @staticmethod
    async def _get_product_groups() -> dict[int, list[str]]:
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
    def _get_all_accounts(cls) -> list[str]:
        """
        Получить названия всех личных кабинетов на WB.
        """
        if not cls.__tokens:
            raise ValueError(f"Не найдены токены аккаунтов WB.")

        return sorted(account.capitalize() for account in cls.__tokens.keys())

    @classmethod
    async def _get_wb_token(cls, account: str) -> str:
        """
        Получить токен ВБ-аккаунта.
        """
        logger.debug(f"Получение токена... {account=}")
        if not cls.__tokens:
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
