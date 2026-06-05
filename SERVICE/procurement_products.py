import asyncio

from pydantic import ValidationError

from DATABASE.database import Database
from DATABASE.postgresql.models.procurement_product import ProcurementProductSheetRow
from DATABASE.postgresql.repositories.procurement_product import ProcurementProductRepository
from googlesheet import PCGoogleSheet
from logger import app_logger as logger
from settings import settings


class ProcurementProductsSheetService:
    """
    Сервис чтения и подготовки данных о товарах из Google-таблицы закупщиков.
    """

    SPREADSHEET_NAME = settings.VAD_SPREADSHEET
    SHEET_NAME = settings.PROCUREMENT_PRODUCTS_SHEET
    HEADER_ROW_INDEX = 1
    DATA_START_ROW_NUMBER = 3

    COLUMN_MAP = {
        "product_id": "Артикул",
        "title": "Название",
        "items_per_box": "Кратность",
        "width": "Ширина шт",
        "length": "Длина",
        "height": "Высота",
        "gross_weight": "Вес брутто транспортного короба, кг",
        "certification_type": "СТР/ЕАС/ничего",
        "color": "Цвет",
        "material": "Материал",
        "supplier": "Поставщик",
    }

    def __init__(self, creds_json: str | None = None):
        self.creds_json = creds_json or settings.CREEDS_FILE_NAME

    async def get_all_sheet_values(self) -> list[list[str]]:
        """
        Получает все значения с листа Google Sheets в отдельном потоке.
        """

        logger.info(
            f"Получение данных из Google Sheet: "
            f"spreadsheet='{self.SPREADSHEET_NAME}', sheet='{self.SHEET_NAME}'"
        )
        values = await asyncio.to_thread(self._get_all_sheet_values_sync)
        logger.info(f"Получено строк из Google Sheet: {len(values)}")

        return values

    async def get_products(self) -> list[ProcurementProductSheetRow]:
        """
        Получает значения из Google Sheets и преобразует строки в модели товаров.
        """

        values = await self.get_all_sheet_values()
        return self.parse_sheet_values(values=values)

    async def save_products_from_google_sheet(self) -> None:
        """
        Получает данные из Google Sheets и сохраняет их в public.stickers_storage.
        """

        logger.info("Старт сохранения товаров закупщиков из Google Sheet.")
        products = await self.get_products()

        if not products:
            logger.info("Нет валидных товаров для сохранения в public.stickers_storage.")
            return

        async with Database() as connection:
            repository = ProcurementProductRepository(db=connection)
            await repository.upsert_products(products=products)

        logger.info("Сохранение товаров закупщиков из Google Sheet завершено.")

    def parse_sheet_values(
        self,
        values: list[list[str]],
    ) -> list[ProcurementProductSheetRow]:
        """
        Преобразует сырые строки Google Sheets в список валидированных моделей.
        """

        if not values:
            logger.info("Google Sheet пустой. Нет данных для преобразования.")
            return []

        if len(values) <= self.HEADER_ROW_INDEX:
            logger.warning("В Google Sheet нет строки заголовков.")
            return []

        headers = values[self.HEADER_ROW_INDEX]
        rows = values[self.HEADER_ROW_INDEX + 1:]
        header_index = self._build_header_index(headers=headers)

        products: list[ProcurementProductSheetRow] = []

        for row_offset, row in enumerate(rows, start=self.DATA_START_ROW_NUMBER):
            raw_data = self._extract_row_data(row=row, header_index=header_index)

            if not raw_data["product_id"]:
                logger.warning(f"Строка {row_offset}: пустой артикул, строка пропущена.")
                continue

            product = self._validate_row_data(
                row_number=row_offset,
                raw_data=raw_data,
            )

            if product is not None:
                products.append(product)

        logger.info(f"Подготовлено валидных строк товаров: {len(products)}")

        return products

    def _get_all_sheet_values_sync(self) -> list[list[str]]:
        """
        Синхронно подключается к Google Sheets и получает все значения листа.
        """

        gs_connect = PCGoogleSheet(
            spreadsheet=self.SPREADSHEET_NAME,
            sheet=self.SHEET_NAME,
            creds_json=self.creds_json,
        )

        return gs_connect.sheet.get_all_values()

    def _build_header_index(self, headers: list[str]) -> dict[str, int]:
        """
        Создает индекс колонок по заголовкам Google Sheets.
        """

        return {header.strip(): index for index, header in enumerate(headers)}

    def _extract_row_data(
        self,
        row: list[str],
        header_index: dict[str, int],
    ) -> dict:
        """
        Извлекает данные одной строки по карте колонок для Pydantic-модели.
        """

        return {
            model_field: self._get_cell_value(
                row=row,
                header_index=header_index,
                column_title=column_title,
            )
            for model_field, column_title in self.COLUMN_MAP.items()
        }

    def _validate_row_data(
        self,
        row_number: int,
        raw_data: dict,
    ) -> ProcurementProductSheetRow | None:
        """
        Валидирует строку и заменяет некорректные nullable-поля на None.
        """

        try:
            return ProcurementProductSheetRow.model_validate(raw_data)
        except ValidationError as error:
            sanitized_data = raw_data.copy()
            product_id = raw_data.get("product_id")

            for validation_error in error.errors():
                field_name = self._get_error_field_name(validation_error)
                field_value = raw_data.get(field_name)

                if field_name == "product_id":
                    logger.warning(
                        f"Строка {row_number}: поле '{field_name}' обязательно, "
                        f"строка пропущена. Значение: {field_value!r}. "
                        f"Ошибка: {validation_error['msg']}"
                    )
                    return None

                logger.warning(
                    f"Строка для товара {product_id}: поле '{field_name}' не прошло валидацию, "
                    f"значение заменено на None. Значение: {field_value!r}. "
                    f"Ошибка: {validation_error['msg']}"
                )
                sanitized_data[field_name] = None

            try:
                return ProcurementProductSheetRow.model_validate(sanitized_data)
            except ValidationError as second_error:
                logger.warning(
                    f"Строка {row_number}: не удалось провалидировать строку "
                    f"после замены некорректных полей на None: {second_error}. "
                    f"Данные: {sanitized_data}"
                )

    @staticmethod
    def _get_error_field_name(validation_error: dict) -> str:
        """
        Возвращает имя поля из ошибки Pydantic.
        """

        location = validation_error.get("loc", ())
        if not location:
            return ""

        return str(location[0])

    @staticmethod
    def _get_cell_value(
        row: list[str],
        header_index: dict[str, int],
        column_title: str,
    ) -> str | None:
        """
        Возвращает значение ячейки по названию колонки или None.
        """

        index = header_index.get(column_title)
        if index is None or index >= len(row):
            return None

        value = str(row[index]).strip()
        return value or None
