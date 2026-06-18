from typing import Optional, AsyncGenerator

from infrastructure.API.wildberries.base.client import HTTPMethod
from infrastructure.API.wildberries.content.base import ContentWBAPI
from infrastructure.API.wildberries.content.schemes.card import Card, CardTrashed
from logger import get_logger

logger = get_logger


class CardsListWBAPI(ContentWBAPI):
    """API-клиент списков карточек товаров WB."""

    WB_CARDS_LIST = "/content/v2/get/cards/list"
    WB_CARDS_TRASH_LIST = "/content/v2/get/cards/trash"

    async def _iter_paginated(
        self,
        endpoint: str,
        payload_template: dict[str, any],
        cursor_key: str = "updatedAt",  # какое поле использовать для курсора
    ) -> AsyncGenerator[list[dict[str, any]], None]:
        """Пагинатор для списков карточек."""
        payload = payload_template.copy()
        limit = min(payload.get("settings", {}).get("cursor", {}).get("limit", 100), 100)
        payload["settings"]["cursor"]["limit"] = limit

        while True:
            response = await self._make_request(endpoint, HTTPMethod.POST, payload=payload)
            cards = response.get("cards", [])

            if not cards:
                break

            yield cards

            cursor = response.get("cursor", {})

            if not cursor or cursor.get("total", 0) < limit:
                break

            payload["settings"]["cursor"][cursor_key] = cursor[cursor_key]
            payload["settings"]["cursor"]["nmID"] = cursor["nmID"]
        
    async def iter_exists_cards(
        self,
        vendor_code: Optional[str] = None,
        nm_id: Optional[int] = None,
        object_id: Optional[int] = None,
        ascending: bool = False,
        with_photo: int = -1,
    ) -> AsyncGenerator[Card, None]:
        """Генератор списка созданных карточек."""
        payload = {
            "settings": {
                "cursor": {"limit": 100},
                "filter": {"withPhoto": with_photo},
                "sort": {"ascending": ascending}
            }
        }

        if vendor_code and nm_id:
            raise ValueError(
                f"[{self.account_name}] Ошибка при поиске карточек: "
                "Переданы два параметра (можно искать по vendor_code или nm_id)."
            )

        if vendor_code or nm_id:
            payload["settings"]["filter"]["textSearch"] = vendor_code or str(nm_id)

        if object_id:
            payload["settings"]["filter"]["objectIDs"] = [object_id]

        async for cards in self._iter_paginated(self.WB_CARDS_LIST, payload, cursor_key="updatedAt"):
            for card in cards:
                yield Card.model_validate(card)

    async def iter_trashed_cards(
        self,
        vendor_code: Optional[str] = None,
        nm_id: Optional[int] = None,
    ) -> AsyncGenerator[CardTrashed, None]:
        """Генератор списка карточек в корзине."""
        payload = {
            "settings": {
                "cursor": {"limit": 100},
                "sort": {"ascending": False}
            }
        }

        if vendor_code or nm_id:
            payload["settings"]["filter"] = {"textSearch": vendor_code or str(nm_id)}

        async for cards in self._iter_paginated(self.WB_CARDS_TRASH_LIST, payload, cursor_key="trashedAt"):
            for card in cards:
                yield CardTrashed.model_validate(card)

class CardsWBAPI(CardsListWBAPI):
    """API-клиент карточек товаров WB."""

    WB_CARDS_JOIN = "/content/v2/cards/moveNm"
    WB_CARD_SPLIT = "/content/v2/cards/moveNm"

    async def get_card(
        self,
        nm_id: Optional[int] = None,
        vendor_code: Optional[str] = None,
    ) -> Optional[Card]:
        """Найти карточку товара по nm_id или vendor_code."""
        async for card in self.iter_exists_cards(nm_id=nm_id, vendor_code=vendor_code):
            if card.nm_id == nm_id or card.vendor_code == vendor_code:
                return card

        return None

    async def get_all_cards(self) -> list[Card]:
        """Получить все карточки из личного кабинета."""
        cards = []

        async for card in self.iter_exists_cards():
            cards.append(card)

        return cards

    async def get_all_trashed_cards(self) -> list[CardTrashed]:
        """Получить все карточки из личного кабинета."""
        cards = []

        async for card in self.iter_trashed_cards():
            cards.append(card)

        return cards

    async def join_cards(self, imt_id: int, nm_ids: list[int]) -> dict[str, any]:
        """Объединить карточки товаров."""
        payload = {
            "targetIMT": imt_id,
            "nmIDs": list(nm_ids)
        }
        return await self._make_request(self.WB_CARDS_JOIN, HTTPMethod.POST, payload=payload)

    async def split_card(self, nm_id: int):
        payload = {
            "nmIDs": [nm_id]
        }
        await self._make_request(self.WB_CARD_SPLIT, HTTPMethod.POST, payload=payload)
