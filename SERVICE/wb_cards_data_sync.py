import asyncio
import datetime
from typing import Sequence
import time

import aiohttp

from APIWildberries.prices_and_discounts import ListOfGoodsPricesAndDiscounts
from APIWildberries.tariffs import CommissionTariffs
from logger import app_logger as logger
from infrastructure.API.wildberries.content.cards import CardsWBAPI
from infrastructure.API.wildberries.content.schemes.card import Card
from infrastructure.API.rate_limiters.wb_limiter import global_wb_rate_limiter
from DATABASE.database import Database
from DATABASE.postgresql.repositories.card_data import CardData
from DATABASE.postgresql.repositories.unit_economics import UnitEconomicsTable
from DATABASE.postgresql.repositories.article import ArticleTable
from DATABASE.postgresql.repositories.cost_price import CostPriceTable
from DATABASE.postgresql.models.cost_price import CostPriceDBContainer
from settings import get_wb_tokens
from utils import calculate_sum_for_logistic, process_local_vendor_code

from pydantic import BaseModel


class WBPriceDiscount(BaseModel):
    price: int
    discount: int


class MarketplaceBoxTariff(BaseModel):
    box_delivery_base: str
    box_delivery_liter: str


class PreparedCardData(BaseModel):
    logistic_from_wb_wh_to_opp: float | None
    commission_wb: float | None
    article_id: int
    length: int | None
    width: int | None
    height: int | None
    subject_name: str | None
    barcode: str | None
    local_vendor_code: str
    vendor_code: str
    account: str
    skus: list[str]
    weight_brutto: float | None
    chrt_id: int | None
    wb_name: str | None
    wb_description: str | None
    vat_rate: int | None
    photo_link: str | None
    price: int | None
    discount: int | None


class WBCardsDataSyncService:
    IS_RUNNING = False
    _tokens = None

    @classmethod
    async def execute(cls):
        """
        Выполнить обновление данных по карточкам товаров со всех кабинетов WB.
        """
        if cls.IS_RUNNING:
            logger.warning("Обновление состояния карточек уже выполняется.")
            return

        logger.info("Старт обновления состояния карточек со всех кабинетов...")
        cls.IS_RUNNING = True
        start_time = time.perf_counter()

        try:
            logger.debug("Получение токенов...")
            cls._tokens = await get_wb_tokens()
            logger.debug(f"Загрузка аккаунтов в rate_limiter...")
            accounts = cls._get_all_accounts()
            global_wb_rate_limiter.set_active_accounts(accounts)
            logger.debug(f"Старт основного метода по обновлению...")
            await cls._actualize_card_data_in_db()
        except Exception as e:
            logger.exception(f"Необработанное исключение во время обновления состояния карточек по всем кабинетам: {e}")
        finally:
            cls.IS_RUNNING = False
            cls._tokens = None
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
    def _get_all_accounts(cls) -> list:
        """Получить названия всех личных кабинетов на WB."""
        if not cls._tokens:
            raise ValueError(f"Не найдены токены аккаунтов WB.")

        return sorted(cls._tokens.keys())

    @classmethod
    async def _actualize_card_data_in_db(cls):
        logger.info(f"Основной метод обновления состояния данных карточек по всем кабинетам.")
        accounts = cls._get_all_accounts()

        logger.debug(f"Получение данных с WB...")
        async with aiohttp.ClientSession() as session:
            async with asyncio.TaskGroup() as group:
                # получение данных по карточкам с ВБ
                get_data_tasks = [group.create_task(
                    cls._get_actually_data_by_account(
                        account=account,
                        session=session,
                    )
                ) for account in accounts]

                # получение закупочных цен из бд
                cost_prices_task = group.create_task(cls._get_cost_prices_by_wild())

        card_data_from_wb_results = [task.result() for task in get_data_tasks]
        cost_prices = cost_prices_task.result()

        logger.debug(f"Подготовка данных к сохранению...")
        to_update_card_data = []
        to_update_article = []
        to_update_unit_economics = []
        current_time = datetime.datetime.today()

        for card_data_from_wb in card_data_from_wb_results:
            for prepared_card in card_data_from_wb:
                try:
                    to_article, to_card_data, to_unit_economics = cls._prepared_data_for_load_db(
                        prepared_card=prepared_card,
                        updated_time=current_time,
                        cost_prices=cost_prices
                    )

                    to_update_article.append(to_article)
                    to_update_card_data.append(to_card_data)
                    to_update_unit_economics.append(to_unit_economics)
                except Exception as e:
                    logger.exception(f"Необработанное исключение: {prepared_card=} | {e}")

        logger.debug(f"Сохранение данных в БД...")
        async with Database() as db:
            async with db.acquire() as connection:
                async with connection.transaction():
                    card_data_db = CardData(db=connection)
                    article = ArticleTable(db=connection)
                    unit_economics = UnitEconomicsTable(db=connection)
                    await article.update_article_data(data=to_update_article)
                    await card_data_db.update_card_data(data=to_update_card_data)
                    await unit_economics.update_data(data=to_update_unit_economics)

    @classmethod
    async def _get_actually_data_by_account(
            cls,
            account: str,
            session: aiohttp.ClientSession,
    ) -> list[PreparedCardData]:
        """
        Получение данных по кабинету:
            article_id, account, length, width, height, barcode, local_vendor_code, vendor_code,
            skus, photo_link, logistic_from_wb_wh_to_opp, commission_wb, price, discount, subject_name, chrt_id,
            wb_name, wb_description, vat_rate
        """
        logger.info(f"Старт получения данных по состоянию карточек с ВБ для аккаунта {account}...")

        # Получаем все карточки с аккаунта
        all_cards = await cls._get_all_cards_from_wb_account(session=session, account=account)
        all_nm_ids = {card.nm_id for card in all_cards}  # все артикулы карточек
        subject_names = {card.subject_name for card in all_cards}  # все названия предметов из карточек

        async with asyncio.TaskGroup() as group:
            prices_discount_task = group.create_task(
                cls._get_price_and_discount_from_wb_account(account=account, nm_ids=all_nm_ids)
            )
            box_tariffs_task = group.create_task(cls._get_marketplace_box_tariffs(account))
            subject_commissions_task = group.create_task(cls._get_commission_on_subjects(
                account=account,
                subject_names=subject_names,
            ))

        all_prices_discount = prices_discount_task.result()
        box_tariffs = box_tariffs_task.result()
        subject_commissions = subject_commissions_task.result()

        # Объединяем все данные для карточек
        prepared_data = cls._prepare_cards_data(
            account=account,
            cards=all_cards,
            price_discount_map=all_prices_discount,
            box_tariff_data=box_tariffs,
            subject_commissions=subject_commissions,
        )

        logger.info(f"Получение данных по состоянию карточек с ВБ для аккаунта {account} завершено. {len(prepared_data)=}")
        return prepared_data

    @classmethod
    async def _get_wb_token(cls, account: str) -> str:
        """
        Получить токен ВБ-аккаунта.
        """
        logger.debug(f"Получение токена... {account=}")
        if not cls._tokens:
            raise ValueError(f"Не найдены токены аккаунтов WB.")

        try:
            token = cls._tokens[account.capitalize()]
            return token
        except KeyError:
            message = f"Не найден токен для акканта: {account=}"
            logger.error(message)
            raise KeyError(message)

    @classmethod
    async def _get_price_and_discount_from_wb_account(
            cls,
            account: str,
            nm_ids: Sequence[int]
    ) -> dict[int, WBPriceDiscount]:
        """
        Получить цены и скидки для карточек с аккаунта.
        """
        logger.info(f"Получение цен и скидок для аккаунта {account}...")

        if not nm_ids:
            logger.debug(f"Нет артикулов для запроса цен и скидок аккаунта: {account=}")
            return {}

        token = await cls._get_wb_token(account=account)
        wb_client = ListOfGoodsPricesAndDiscounts(token=token)
        result = await wb_client.get_log_for_nm_ids_async(
            filter_nm_ids=list(nm_ids),
            account=account,
        )

        logger.info(f"Получение цен и скидок для аккаунта {account} завершено.")
        return cls._normalize_price_discount_data(result)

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

    @classmethod
    async def _get_marketplace_box_tariffs(
            cls,
            account: str,
    ) -> MarketplaceBoxTariff | None:
        """
        Получить значения тарифов на перевозку коробов.
        """
        logger.info(f"Получение тарифов на перевозку коробов через аккаунт {account}...")
        token = await cls._get_wb_token(account=account)
        wb_client = CommissionTariffs(token=token)
        result = await wb_client.get_tariffs_box_from_marketplace_async()
        return MarketplaceBoxTariff(
            box_delivery_base=result["boxDeliveryBase"],
            box_delivery_liter=result["boxDeliveryLiter"]
        ) if result is not None else None

    @classmethod
    async def _get_commission_on_subjects(
            cls,
            account: str,
            subject_names: Sequence[str],
    ) -> dict[str, float]:
        """
        Получить комиссии по предметам.
        """
        logger.info(f"Получение значений комиссия по предматам через аккаунт {account}...")

        if not subject_names:
            logger.debug(f"Нет предметов для получения комиссий.")
            return

        token = await cls._get_wb_token(account=account)
        wb_client = CommissionTariffs(token=token)
        result = await wb_client.get_commission_on_subject_async(list(subject_names))
        return result or {}

    @classmethod
    def _prepare_cards_data(
            cls,
            account: str,
            cards: list[Card],
            price_discount_map: dict[int, WBPriceDiscount],
            box_tariff_data: MarketplaceBoxTariff,
            subject_commissions: dict[str, float],
    ) -> list[PreparedCardData]:
        result: list[PreparedCardData] = []
        tariff_for_one_liter=float(box_tariff_data.box_delivery_base.replace(",", "."))
        tariff_for_next_liters=float(box_tariff_data.box_delivery_liter.replace(",", "."))

        for card in cards:
            local_vendor_code = process_local_vendor_code(card.vendor_code)
            logistic_from_wb_wh_to_opp = None

            if local_vendor_code and local_vendor_code != "не найдено":
                logistic_from_wb_wh_to_opp = calculate_sum_for_logistic(
                    for_one_liter=tariff_for_one_liter,
                    next_liters=tariff_for_next_liters,
                    height=card.dimensions.height,
                    length=card.dimensions.length,
                    width=card.dimensions.width,
                )

            subject_commision = subject_commissions.get(card.subject_name)
            price_discount = price_discount_map.get(card.nm_id)
            price = price_discount.price if price_discount else None
            discount = price_discount.discount if price_discount else None

            result.append(PreparedCardData(
                logistic_from_wb_wh_to_opp=logistic_from_wb_wh_to_opp,
                commission_wb=subject_commision,
                article_id=card.nm_id,
                length=card.dimensions.length,
                width=card.dimensions.width,
                height=card.dimensions.height,
                subject_name=card.subject_name,
                barcode=card.sizes[0].skus[-1],
                local_vendor_code=local_vendor_code,
                vendor_code=card.vendor_code,
                account=account,
                skus=card.sizes[0].skus,
                weight_brutto=card.dimensions.weight_brutto,
                chrt_id=card.sizes[0].chrt_id,
                wb_name=card.title,
                wb_description=card.description,
                vat_rate=cls._extract_vat_rate(card),
                photo_link=card.photos[0]["tm"] if card.photos else "НЕТ",
                price=price,
                discount=discount,
            ))

        return result

    @staticmethod
    def _normalize_price_discount_data(
            data: dict[int, dict[str, int]]
    ) -> dict[int, WBPriceDiscount]:
        return {
            nm_id: WBPriceDiscount(
                price=v["price"],
                discount=v["discount"],
            ) for nm_id, v in data.items()
        }

    @staticmethod
    def _extract_vat_rate(card: Card) -> int | None:
        vat_char_id = 15001405

        value = next(
            (
                ch.value
                for ch in card.characteristics 
                if ch.id == vat_char_id
            )
        , None)

        if value and isinstance(value, list):
            try:
                return int(value[0])
            except:
                return None

    @staticmethod
    async def _get_cost_prices_by_wild() -> CostPriceDBContainer:
        """
        Получить закупачные цены для вилдов.
        """
        async with Database() as db:
            async with db.acquire() as conn:
                cost_price = await CostPriceTable(db=conn).get_current_data()
                return CostPriceDBContainer(cost_price)  # получение закупочной стоимости по wild

    @staticmethod
    def _prepared_data_for_load_db(
            prepared_card: PreparedCardData,
            updated_time: datetime.datetime,
            cost_prices: CostPriceDBContainer,  
    ) -> tuple[tuple, tuple, tuple]:
        """
        Подготовить данные для загрузки в БД.
        """
        article_update_data = (
            prepared_card.article_id,
            prepared_card.account.upper(),
            prepared_card.local_vendor_code,
            prepared_card.vendor_code,
        )

        card_data_update_data = (
            prepared_card.article_id,
            prepared_card.barcode,
            prepared_card.commission_wb,
            prepared_card.discount,
            prepared_card.height,
            prepared_card.length,
            prepared_card.logistic_from_wb_wh_to_opp,
            prepared_card.photo_link,
            prepared_card.price,
            prepared_card.subject_name,
            prepared_card.width,
            updated_time,
            prepared_card.weight_brutto,
            prepared_card.chrt_id,
            prepared_card.wb_name,
            prepared_card.wb_description,
            prepared_card.vat_rate,
        )

        cost_price = cost_prices.local_vendor_code.get(prepared_card.local_vendor_code)

        if cost_price is not None:
            cost_price = cost_price.purchase_price

        percent_by_tax = 8  # TODO: перенести данные в бд, вставка от запроса api, вставка значения по умолчанию
        unit_economics_update_data = (
            prepared_card.article_id, 
            prepared_card.commission_wb,
            prepared_card.discount,
            prepared_card.logistic_from_wb_wh_to_opp,
            prepared_card.price,
            cost_price,
            percent_by_tax,
            updated_time,
        )

        return article_update_data, card_data_update_data, unit_economics_update_data
