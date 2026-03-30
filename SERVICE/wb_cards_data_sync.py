import asyncio
from typing import Sequence

import aiohttp

from APIWildberries.prices_and_discounts import ListOfGoodsPricesAndDiscounts
from APIWildberries.tariffs import CommissionTariffs
from logger import app_logger as logger
from infrastructure.API.wildberries.content.cards import CardsWBAPI
from infrastructure.API.wildberries.content.schemes.card import Card
from settings import get_wb_tokens
from utils import calculate_sum_for_logistic

from pydantic import BaseModel


class WBPriceDiscount(BaseModel):
    price: int
    discount: int


class MarketplaceBoxTariff(BaseModel):
    box_delivery_base: str
    box_delivery_liter: str


class PreparedCardData(BaseModel):
    logistic_from_wb_wh_to_opp: float
    commission_wb: float
    article_id: int
    length: int
    width: int
    height: int
    subject_name: str
    barcode: str
    vendor_code: str
    account: str
    skus: list[str]
    weight_brutto: float
    chrt_id: int
    wb_name: str | None
    wb_description: str | None
    vat_rate: int | None
    photo: str | None
    price: int
    discount: int


class WBCardsDataSyncService:
    def __init__(self):
        self._tokens = None

    async def _get_wb_token(self, account: str) -> str:
        """
        Получить токен ВБ-аккаунта.
        """
        if not self._tokens:
            self._tokens = await get_wb_tokens()

        try:
            token = self._tokens.get(account.capitalize()) or self._tokens.get(account.upper())

            if not token:
                raise KeyError

            return token
        except KeyError:
            message = f"Не найден токен для акканта: {account=}"
            logger.error(message)
            raise KeyError(message)

    async def _get_all_cards_from_wb_account(
            self,
            session: aiohttp.ClientSession,
            account: str
    ) -> list[Card]:
        """
        Получить все карточки с аккаунта.
        """
        wb_client = CardsWBAPI(session=session, account_name=account)
        return await wb_client.get_all_cards()

    def _normalize_price_discount_data(
            self,
            data: dict[int, dict[str, int]]
    ) -> dict[int, WBPriceDiscount]:
        return {
            nm_id: WBPriceDiscount(
                price=v["price"],
                discount=v["discount"],
            ) for nm_id, v in data.items()
        }

    async def _get_price_and_discount_from_wb_account(
            self,
            account: str,
            nm_ids: Sequence[int]
    ) -> dict[int, WBPriceDiscount]:
        """
        Получить цены и скидки для карточек с аккаунта.
        """
        if not nm_ids:
            logger.debug(f"Нет артикулов для запроса цен и скидок аккаунта: {account=}")
            return {}

        token = await self._get_wb_token(account=account)
        wb_client = ListOfGoodsPricesAndDiscounts(token=token)
        result = await wb_client.get_log_for_nm_ids_async(
            filter_nm_ids=list(nm_ids),
            account=account,
        )
        return self._normalize_price_discount_data(result)


    async def _get_marketplace_box_tariffs(
            self,
            account: str,
    ) -> MarketplaceBoxTariff | None:
        """
        Получить значения тарифов на перевозку коробов.
        """
        token = await self._get_wb_token(account=account)
        wb_client = CommissionTariffs(token=token)
        result = await wb_client.get_tariffs_box_from_marketplace_async()

        return MarketplaceBoxTariff(
            box_delivery_base=result["boxDeliveryBase"],
            box_delivery_liter=result["boxDeliveryLiter"]
        ) if result is not None else None


    async def _get_commission_on_subjects(
            self,
            account: str,
            subject_names: Sequence[str],
    ) -> dict[str, float]:
        """
        Получить комиссии по предметам.
        """
        if not subject_names:
            return

        token = await self._get_wb_token(account=account)
        wb_client = CommissionTariffs(token=token)
        result = await wb_client.get_commission_on_subject_async(list(subject_names))
        return result or {}
    
    def _extract_vat_rate(card: Card) -> int | None:
        """
        Извлечь значение НДС из характеристик карточки товара.
        """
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

    def _prepare_cards_data(
            self,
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
            logistic_from_wb_wh_to_opp = calculate_sum_for_logistic(
                for_one_liter=tariff_for_one_liter,
                next_liters=tariff_for_next_liters,
                height=card.dimensions.height,
                length=card.dimensions.length,
                width=card.dimensions.width,
            )
            subject_commision = subject_commissions.get(card.subject_name)
            price_discount = price_discount_map.get(card.nm_id)

            result.append(PreparedCardData(
                logistic_from_wb_wh_to_opp=logistic_from_wb_wh_to_opp,
                commission_wb=subject_commision,
                article_id=card.nm_id,
                length=card.dimensions.length,
                width=card.dimensions.width,
                height=card.dimensions.height,
                subject_name=card.subject_name,
                barcode=card.sizes[0].skus[-1],
                vendor_code=card.vendor_code,
                account=account,
                skus=card.sizes[0].skus,
                weight_brutto=card.dimensions.weight_brutto,
                chrt_id=card.sizes[0].chrt_id,
                wb_name=card.title,
                wb_description=card.description,
                vat_rate=self._extract_vat_rate(card),
                photo=card.photos[0] if card.photos else "НЕТ",
                price=price_discount.price if price_discount else None,
                discount=price_discount.discount if price_discount else None,
            ))

            return result

    async def get_actually_data_by_account(
            self,
            account: str,
            session: aiohttp.ClientSession,
    ):
        """Получение данных по кабинету:
              article_id, account, length, width, height, barcode, local_vendor_code, vendor_code,
              skus, photo_link, logistic_from_wb_wh_to_opp, commission_wb, price, discount, subject_name, chrt_id,
              wb_name, wb_description, vat_rate
        """

        # Получаем все карточки с аккаунта
        all_cards = await self._get_all_cards_from_wb_account(session=session, account=account)
        all_nm_ids = {card.nm_id for card in all_cards}  # все артикулы карточек
        subject_names = {card.subject_name for card in all_cards}  # все названия предметов из карточек

        async with asyncio.TaskGroup() as group:
            prices_discount_task = group.create_task(
                self._get_price_and_discount_from_wb_account(account=account, nm_ids=all_nm_ids)
            )
            box_tariffs_task = group.create_task(self._get_marketplace_box_tariffs(account))
            subject_commissions_task = group.create_task(self._get_commission_on_subjects(
                account=account,
                subject_names=subject_names,
            ))

        all_prices_discount = prices_discount_task.result()
        box_tariffs = box_tariffs_task.result()
        subject_commissions = subject_commissions_task.result()

        # Объединяем все данные для карточек
        prepared_data = self._prepare_cards_data(
            account=account,
            cards=all_cards,
            price_discount_map=all_prices_discount,
            box_tariff_data=box_tariffs,
            subject_commissions=subject_commissions,
        )

        return prepared_data
