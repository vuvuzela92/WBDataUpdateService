import asyncio
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Callable, Literal, TypeVar
from collections import defaultdict

from DATABASE.database import Database
from DATABASE.postgresql.repositories.article import ArticleTable
from DATABASE.postgresql.repositories.card_status import CardStatusEnum, CardStatusRepository
from googlesheet import PCGoogleSheet, safe_batch_update
from infrastructure.API.rate_limiters.wb_limiter import global_wb_rate_limiter
from infrastructure.API.wildberries.base.exceptions import WBAPIError
from infrastructure.API.wildberries import Card, CardTrashed, CardsWBAPI
from logger import get_logger
from response import AsyncHttpClient
from settings import Setting, get_wb_tokens
from utils import column_index_to_letter, process_local_vendor_code


logger = get_logger()

T = TypeVar("T")


@dataclass(slots=True)
class CertificateData:
    """
    Данные сертификата товара.
    """

    doc_type: Literal["certificate", "declaration"]
    doc_number: str
    date_from: date
    date_to: date


class ArticleService:
    def __init__(self):
        self._http_client = AsyncHttpClient()
        self._gs_connector = PCGoogleSheet(
            spreadsheet=Setting().UNIT_SPREADSHEET,
            sheet=Setting().UNIT_SHEET,
            creds_json=Setting().CREEDS_FILE_NAME,
        )

    async def get_nm_ids_by_account(self, account, db):
        """
        Вернуть список артикулов по аккаунту.
        """
        async with db.acquire() as connection:
            article_data = ArticleTable(db=connection)
            result = await article_data.get_account_articles(account=account)
        return result

    async def get_articles_by_account(self) -> dict[str, list[int]]:
        """
        Вернуть карточки, сгруппированные по аккаунтам.
        """
        async with Database() as connection:
            article_data = ArticleTable(db=connection)
            result = await article_data.get_accounts_and_articles()

        grouped_articles: dict[str, list[int]] = {}
        for row in result:
            account = row["account"]
            nm_id = row["nm_id"]
            grouped_articles.setdefault(account, []).append(nm_id)

        logger.debug(f"Сгруппированы артикула по аккаунтам: {len(grouped_articles)} аккаунтов.")
        return grouped_articles
    
    async def get_article_stocks_from_db(self, db: Database) -> dict[int, int]:
        query = """
            SELECT 
                article_id as nm_id,
                SUM(quantity) AS quantity
            FROM current_stocks_quantity
            GROUP BY article_id
        """
        rows = await db.fetch(query)
        return {row["nm_id"]: row["quantity"] for row in rows}

    async def get_all_nm_ids_from_db_by_accounts(self, db: Database) -> dict[str, set[int]]:
        """
        Получить все nm_id из таблицы article.
        """
        query = """
            SELECT
                nm_id,
                account
            FROM article
        """

        rows = await db.fetch(query)

        nm_id_by_account: dict[str, set[int]] = defaultdict(set)
        
        for row in rows:
            nm_id_by_account[row["account"]].add(row["nm_id"])

        return nm_id_by_account

    async def execute_update_articles(self):
        """
        Обновить данные карточек товаров в БД и google-таблице.
        """
        logger.info("Запущено обновление данных карточек товаров.")

        try:
            async with Database() as db:
                cards_by_account = await self._get_all_cards_by_active_accounts()
                await self.update_all_metadata_in_gsheet(cards_by_account)
                await self.update_articles_in_db(cards_by_account, db=db)
                await self.actualize_cards_statuses(db=db, exists_cards_by_account=cards_by_account)
                await self.update_cards_statuses_in_gsheet(db=db)
            logger.info("Обновление данных карточек товаров завершено.")
        except Exception:
            logger.exception("Ошибка во время обновления данных карточек.")
            raise
        finally:
            await self._http_client.close()

    async def update_articles_in_db(
            self, 
            cards_by_account: dict[str, list[Card]],
            db: Database,
    ):
        """
        Обновить таблицу article в БД.
        """
        accounts_data = self._build_accounts_data(cards_by_account)

        if not accounts_data:
            logger.debug("Нет данных для обновления таблицы article.")
            return

        records = [
            (nm_id, item["account"].upper(), item["local_vendor_code"], item["vendor_code"])
            for nm_id, item in accounts_data.items()
        ]

        logger.debug(f"Подготовлено {len(records)} записей для обновления таблицы article.")

        article_table = ArticleTable(db=db)
        await article_table.update_article_data(data=records)

        logger.debug("Таблица article обновлена.")

    async def update_cards_statuses_in_gsheet(
            self,
            db: Database,
    ):
        """
        Обновить данные по удаленным карточкам в google-таблице.
        """
        logger.info("Запущено обновление ЛК удаленных карточек в google-таблице.")
        # Получить все статусы для карточек
        cards_statuses = await self._get_card_status_map(db=db)
        logger.debug(f"Получено записей о статусах: {len(cards_statuses)}")
        all_values_gsheet = await self._get_all_values_from_gs()
    
        logger.debug("Формируем данные для обновления статусов карточек...")
        statuses_updates = self._prepare_status_updates(
            status_data=cards_statuses,
            all_values=all_values_gsheet,
        )
        
        await self._apply_gsheet_updates(
            updates=[*statuses_updates],
            log_prefix="Столбца 'Статус карточки товара'"
        )
        logger.info("Обновление ЛК удаленных карточек в google-таблице завершено.")

    async def update_all_metadata_in_gsheet(
            self,
            cards_by_account: dict[str, list[Card]],
    ) -> None:
        """
        Обновить данные карточек в google-таблице.
        """
        logger.info("Запущено обновление ЛК, сертификатов и ТНВЭД в google-таблице.")
        all_values = await self._get_all_values_from_gs()

        all_cards: list[Card] = []
        for cards in cards_by_account.values():
            all_cards.extend(cards)

        account_updates = self._prepare_account_updates(
            accounts_data=self._build_accounts_data(cards_by_account),
            all_values=all_values
        )
        certificate_updates = self._prepare_certificate_updates(
            certificates=self._get_certificates_data(all_cards),
            all_values=all_values
        )
        tnved_updates = self._prepare_tnved_updates(
            tnved_data=self._get_tnved_data(all_cards),
            all_values=all_values
        )

        await self._apply_gsheet_updates(
            updates=[*account_updates, *certificate_updates, *tnved_updates],
            log_prefix="колонок ЛК, Сертификат и ТНВЭД",
        )

        logger.info("Обновление ЛК, сертификатов и ТНВЭД в google-таблице завершено.")

    async def actualize_cards_statuses(
            self,
            db: Database,
            exists_cards_by_account: dict[str, list[Card]] | None = None,
    ):
        """
        Актуализировать статусы всех карточек.
        """
        logger.info("Старт актализации статусов карточек в БД...")
        # Все существующие карточки на WB со всех аккаунтов
        logger.debug("Получаем все существующие карточки на WB со всех аккаунтов...")
        exists_cards_on_wb_by_account = exists_cards_by_account or await self._get_all_cards_by_active_accounts()
        exists_cards = {card.nm_id for _, cards in exists_cards_on_wb_by_account.items() for card in cards}
        # Все карточки с WB, которые находятся в корзине
        logger.debug("Получаем все карточки из корзины на WB со всех аккаунтов...")
        trashed_cards_on_wb_by_account = await self._get_all_trashed_cards_by_active_accounts()
        trashed_cards = {card.nm_id for _, cards in trashed_cards_on_wb_by_account.items() for card in cards}
        # Все карточки, которые есть на WB
        all_cards_on_wb = exists_cards | trashed_cards
        # текущие остатки карточек из БД
        logger.debug("Получаем остатки по всем карточкам из БД...")
        all_stocks = await self.get_article_stocks_from_db(db=db)
        # Все артикулы карточек из БД по аккаунтам
        logger.debug("Получаем все артикулы из БД...")
        all_articles_from_db_by_accounts = await self.get_all_nm_ids_from_db_by_accounts(db=db)
        # Все артикулы карточек в БД
        all_articles_from_db = {nm_id for _, nm_ids in all_articles_from_db_by_accounts.items() for nm_id in nm_ids}
        # Карточки, которые закрыты или в процессе закрытия по аккаунтам
        logger.debug("Получаем все закрытые карточки из БД...")
        closed_cards = await self._get_closed_cards(db=db, nm_ids=all_articles_from_db)

        # Карточки, которые имеют положительные остатки и не закрыты
        
        logger.debug("Определяем активные карточки...")
        active_cards = {nm_id for nm_id in exists_cards if all_stocks.get(nm_id, 0) > 0 and nm_id not in closed_cards}
        # Карточки, которых нет ни среди существующих на ВБ, ни в корзине на ВБ
        logger.debug("Определяем удаленные карточки...")
        deleted_cards = {nm_id for nm_id in all_articles_from_db if nm_id not in all_cards_on_wb}

        # Обновить статусы карточек
        logger.debug("Обновляем статусы по карточкам в БД...")
        await self._update_card_statuses(
            db=db,
            active_cards=active_cards,
            trashed_cards=trashed_cards,
            deleted_cards=deleted_cards,
            all_cards_by_accounts=all_articles_from_db_by_accounts,
        )

        logger.info("Заврешили актализацию статусов карточек в БД.")

    async def _update_card_statuses(
            self,
            db: Database,
            active_cards: set[int],
            deleted_cards: set[int],
            trashed_cards: set[int],
            all_cards_by_accounts: dict[str, set[int]]
    ):
        """
        Обовить статусы карточек в БД.
        """
        active_cards_by_account: dict[str, list[int]] = defaultdict(list)
        deleted_cards_by_account: dict[str, list[int]] = defaultdict(list)
        trashed_cards_by_account: dict[str, list[int]] = defaultdict(list)
        status_data_pairs: list[tuple[CardStatusEnum, dict[str, list[int]]]] = [
            (CardStatusEnum.active, active_cards_by_account), 
            (CardStatusEnum.deleted, deleted_cards_by_account), 
            (CardStatusEnum.trashed, trashed_cards_by_account)
        ]

        for account, nm_ids in all_cards_by_accounts.items():
            for nm_id in nm_ids:
                if nm_id in active_cards:
                    active_cards_by_account[account].append(nm_id)
                elif nm_id in trashed_cards:
                    trashed_cards_by_account[account].append(nm_id)
                elif nm_id in deleted_cards:
                    deleted_cards_by_account[account].append(nm_id)

        repo = CardStatusRepository(db=db)
        for target_status, data_set in status_data_pairs:
            for account, nm_ids in data_set.items():
                await repo.update_card_status(
                    account=account,
                    nm_ids=nm_ids,
                    new_status=target_status,
                )

    async def _get_closed_cards(self, db: Database, nm_ids: list[int]) -> set[int]:
        """
        Получить закрытые карточки товара.
        """
        repo = CardStatusRepository(db=db)
        closed_cards = await repo.get_cards_by_status(
            nm_ids=nm_ids,
            statuses=[CardStatusEnum.closed, CardStatusEnum.closing_pending]
        )

        return {nm_id for _, nm_ids in closed_cards.items() for nm_id in nm_ids}

    async def _get_card_status_map(self, db: Database) -> dict[int, str]:
        """
        Получить статусы карточек товара из БД.
        """
        # Получить все артикулы из БД
        logger.debug("Получаем все артикулы карточек из БД...")
        all_nm_ids_by_accounts = await self.get_all_nm_ids_from_db_by_accounts(db=db)
        all_nm_ids = [nm_id for _, nm_ids in all_nm_ids_by_accounts.items() for nm_id in nm_ids]

        repo = CardStatusRepository(db=db)
        logger.debug("Получаем все статусы карточек из БД...")
        cards_statuses = await repo.get_status_by_nm_ids(nm_ids=all_nm_ids)

        return {nm_id: cards_statuses.get(nm_id, CardStatusEnum.active.value) for nm_id in all_nm_ids}


    async def _get_all_values_from_gs(self) -> list[list[str]]:
        """
        Получить все данные из google-таблицы.
        """
        logger.debug("Читаем все данные из google-таблицы.")
        result = await asyncio.to_thread(self._gs_connector.sheet.get_all_values)
        logger.debug(f"Из google-таблицы получено {len(result)} строк.")
        return result

    @staticmethod
    def _build_accounts_data(
        cards_by_account: dict[str, list[Card]],
    ) -> dict[int, dict[str, str]]:
        """
        Подготовить данные аккаунтов для обновления таблицы.
        """
        result: dict[int, dict[str, str]] = {}

        for account, cards in cards_by_account.items():
            for card in cards:
                result[card.nm_id] = {
                    "account": account,
                    "vendor_code": card.vendor_code,
                    "local_vendor_code": process_local_vendor_code(card.vendor_code),
                }

        logger.debug(f"Подготовлены данные ЛК для {len(result)} карточек.")
        return result

    def _get_certificates_data(
        self,
        cards: list[Card],
    ) -> dict[int, CertificateData | None]:
        """
        Получить данные по сертификатам карточек.
        """
        logger.debug(f"Получаем данные сертификатов и деклараций для {len(cards)} карточек.")

        result: dict[int, CertificateData | None] = {}
        for card in cards:
            characteristics_map = self._build_characteristics_map(card)

            declaration_number = characteristics_map.get(15001135)
            certificate_number = characteristics_map.get(15001136)
            date_from_raw = characteristics_map.get(15001137)
            date_to_raw = characteristics_map.get(15001138)

            doc_number = certificate_number or declaration_number
            if not doc_number or not date_from_raw or not date_to_raw:
                result[card.nm_id] = None
                continue

            date_from = self._parse_characteristic_date(date_from_raw)
            date_to = self._parse_characteristic_date(date_to_raw)

            if not date_from or not date_to:
                logger.debug(f"Не удалось распарсить даты сертификата для карточки {card.nm_id}.")
                result[card.nm_id] = None
                continue

            doc_type: Literal["certificate", "declaration"] = (
                "certificate" if certificate_number else "declaration"
            )

            result[card.nm_id] = CertificateData(
                doc_type=doc_type,
                doc_number=doc_number,
                date_from=date_from,
                date_to=date_to,
            )

        return result

    def _get_tnved_data(self, cards: list[Card]) -> dict[int, str]:
        """
        Получить данные ТНВЭД по карточкам.
        """
        logger.debug(f"Получаем данные ТН ВЭД для {len(cards)} карточек.")

        result: dict[int, str] = {}
        for card in cards:
            characteristics_map = self._build_characteristics_map(card)
            tnved = characteristics_map.get(15004139) or characteristics_map.get(15000001)

            if not tnved:
                result[card.nm_id] = ""
                continue

            result[card.nm_id] = tnved

        return result

    def _build_characteristics_map(self, card: Card) -> dict[int, str]:
        """
        Собрать значения характеристик карточки по id.
        """
        result: dict[int, str] = {}

        for characteristic in card.characteristics:
            value = self._extract_characteristic_value(characteristic.value)
            if value is None:
                continue

            result[characteristic.id] = value

        return result

    @staticmethod
    def _extract_characteristic_value(value: Any) -> str | None:
        """
        Получить строковое значение характеристики.
        """
        if value is None:
            return None

        if isinstance(value, list):
            extracted = next((item for item in value if item not in (None, "")), None)
            return str(extracted).strip() if extracted is not None else None

        string_value = str(value).strip()
        return string_value or None

    @staticmethod
    def _parse_characteristic_date(value: str) -> date | None:
        """
        Преобразовать строку характеристики в дату.
        """
        normalized_value = value.strip()

        for date_format in ("%d.%m.%Y", "%Y-%m-%d", "%d/%m/%Y"):
            try:
                return datetime.strptime(normalized_value, date_format).date()
            except ValueError:
                continue

        return None

    def _prepare_status_updates(
            self,
            status_data: dict[int, str],
            all_values: list[list[str]] | None = None,
    ) -> list[dict[str, Any]]:
        """
        Подготовить данные по статусам для обновления колонки Статуса карточек.
        """
        return self._build_column_updates(
            values_by_nm_id=status_data,
            target_header="Статус карточки товара",
            value_getter=str,
            all_values=all_values,
        )

    def _prepare_account_updates(
        self,
        accounts_data: dict[int, dict[str, str]],
        all_values: list[list[str]] | None = None,
    ) -> list[dict[str, Any]]:
        """
        Подготовить обновления колонки ЛК.
        """
        return self._build_column_updates(
            values_by_nm_id=accounts_data,
            target_header="ЛК",
            value_getter=lambda item: item["account"].capitalize(),
            all_values=all_values,
        )

    def _prepare_certificate_updates(
        self,
        certificates: dict[int, CertificateData | None],
        all_values: list[list[str]],
    ) -> list[dict[str, Any]]:
        """
        Подготовить обновления колонки Сертификат.
        """
        return self._build_column_updates(
            values_by_nm_id=certificates,
            target_header="Сертификат",
            value_getter=self._certificate_to_string,
            all_values=all_values,
        )

    def _prepare_tnved_updates(
        self,
        tnved_data: dict[int, str],
        all_values: list[list[str]],
    ) -> list[dict[str, Any]]:
        """
        Подготовить обновления колонки ТНВЭД.
        """
        return self._build_column_updates(
            values_by_nm_id=tnved_data,
            target_header="ТН ВЭД",
            value_getter=str,
            all_values=all_values,
        )

    @staticmethod
    def _certificate_to_string(certificate: CertificateData | None) -> str:
        """
        Преобразовать сертификат в строку.
        """
        if certificate is None:
            return ""

        date_format = "%d.%m.%Y"
        return f"{certificate.doc_number}-{certificate.date_from.strftime(date_format)}-{certificate.date_to.strftime(date_format)}"

    @staticmethod
    def _build_column_updates(
        values_by_nm_id: dict[int, T],
        target_header: str,
        value_getter: Callable[[T], str],
        all_values: list[list[str]],
    ) -> list[dict[str, Any]]:
        """
        Собрать обновления для одной колонки таблицы.
        """
        logger.debug(f"Собираем обновления для колонки {target_header} по {len(values_by_nm_id)} артикулам.")

        table_values = all_values

        if not table_values:
            logger.debug(f"Таблица пуста, обновления для колонки {target_header} не нужны.")
            return []

        headers = table_values[0]
        try:
            article_idx = headers.index("Артикул")
            target_idx = headers.index(target_header)
        except ValueError as exc:
            logger.error(f"Не найдена необходимая колонка в таблице: {exc}")
            return []

        target_col_letter = column_index_to_letter(target_idx + 1)
        updates: list[dict[str, Any]] = []

        for row_idx, row in enumerate(table_values[1:], start=2):
            if article_idx >= len(row):
                continue

            nm_id_raw = str(row[article_idx]).strip()
            if not nm_id_raw.isdigit():
                continue

            nm_id = int(nm_id_raw)
            if nm_id not in values_by_nm_id:
                continue

            value = value_getter(values_by_nm_id[nm_id])
            current_value = row[target_idx] if target_idx < len(row) else ""

            if current_value == value:
                continue

            updates.append(
                {
                    "range": f"{target_col_letter}{row_idx}",
                    "values": [[value]],
                }
            )

        logger.debug(f"Подготовлено {len(updates)} обновлений для колонки {target_header}.")
        return updates

    async def _get_all_cards_by_active_accounts(self) -> dict[str, list[Card]]:
        """
        Получить все карточки активных аккаунтов.
        """
        tokens = await get_wb_tokens()
        return await self._get_all_cards_by_accounts(list(tokens.keys()))
    
    async def _get_all_trashed_cards_by_active_accounts(self) -> dict[str, list[Card]]:
        """
        Получить все карточки активных аккаунтов.
        """
        tokens = await get_wb_tokens()
        return await self._get_all_trashed_cards_by_accounts(list(tokens.keys()))

    async def _get_all_cards_by_accounts(
        self,
        accounts: list[str],
    ) -> dict[str, list[Card]]:
        """
        Получить все карточки по списку аккаунтов.
        """
        if not accounts:
            logger.debug("Список аккаунтов пуст.")
            return {}

        global_wb_rate_limiter.set_active_accounts(accounts)
        tasks = {
            account: asyncio.create_task(self._get_all_cards_from_account(account))
            for account in accounts
        }
        result = {
            account: await task
            for account, task in tasks.items()
        }
        logger.debug(f"Получены карточки по {len(result)} аккаунтам.")
        return result
    
    async def _get_all_trashed_cards_by_accounts(
        self,
        accounts: list[str],
    ) -> dict[str, list[CardTrashed]]:
        """
        Получить все карточки из корзины по списку аккаунтов.
        """
        if not accounts:
            logger.debug("Список аккаунтов пуст.")
            return {}

        global_wb_rate_limiter.set_active_accounts(accounts)
        tasks = {
            account: asyncio.create_task(self._get_all_trashed_cards_from_account(account))
            for account in accounts
        }
        result = {
            account: await task
            for account, task in tasks.items()
        }
        logger.debug(f"Получены карточки из корзины по {len(result)} аккаунтам.")
        return result

    async def _get_all_cards_from_account(self, account: str) -> list[Card]:
        """
        Получить все карточки одного аккаунта.
        """
        logger.debug(f"Начинаем получение карточек аккаунта {account}.")
        session = await self._http_client._ensure_session()
        wb_client = CardsWBAPI(
            session=session,
            account_name=account,
        )

        all_nm_ids = set()
        all_cards = []

        for attempt in range(1, 4):
            try:
                cards = await wb_client.get_all_cards()
            except WBAPIError as exc:
                if attempt == 3:
                    raise
                wait_time = attempt * 2
                logger.warning(
                    f"Не удалось получить карточки аккаунта {account}: {exc}. "
                    f"Повтор через {wait_time}с ({attempt}/3)."
                )
                await asyncio.sleep(wait_time)
                continue

            for card in cards:
                if card.nm_id not in all_nm_ids:
                    all_cards.append(card)
                    all_nm_ids.add(card.nm_id)

        logger.debug(f"Получено {len(all_cards)} карточек для аккаунта {account}.")
        return all_cards
    
    async def _get_all_trashed_cards_from_account(self, account: str) -> list[Card]:
        """
        Получить все карточки одного аккаунта из корзины.
        """
        logger.debug(f"Начинаем получение карточек аккаунта {account}.")
        session = await self._http_client._ensure_session()
        wb_client = CardsWBAPI(
            session=session,
            account_name=account,
        )

        all_nm_ids = set()
        all_cards = []

        for attempt in range(1, 4):
            try:
                cards = await wb_client.get_all_trashed_cards()
            except WBAPIError as exc:
                if attempt == 3:
                    raise
                wait_time = attempt * 2
                logger.warning(
                    f"Не удалось получить карточки из корзины аккаунта {account}: {exc}. "
                    f"Повтор через {wait_time}с ({attempt}/3)."
                )
                await asyncio.sleep(wait_time)
                continue

            for card in cards:
                if card.nm_id not in all_nm_ids:
                    all_cards.append(card)
                    all_nm_ids.add(card.nm_id)

        logger.debug(f"Получено {len(all_cards)} карточек для аккаунта {account}.")
        return all_cards

    async def _apply_gsheet_updates(
        self,
        updates: list[dict[str, Any]],
        log_prefix: str,
    ) -> None:
        """
        Применить пакет обновлений к google-таблице.
        """
        if not updates:
            logger.debug(f"Нет изменений для {log_prefix}.")
            return

        logger.debug(f"Применяем {len(updates)} обновлений для {log_prefix}.")
        await asyncio.to_thread(
            safe_batch_update,
            sheet=self._gs_connector.sheet,
            updates=updates,
            chunk_size=1000,
            max_retries=5,
        )
        logger.debug(f"Обновления для {log_prefix} применены.")
