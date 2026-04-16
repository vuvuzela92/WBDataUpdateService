from pydantic import ValidationError


from DATABASE.database import Database
from DATABASE.postgresql.models.stickers import BoxData
from DATABASE.postgresql.repositories.stickers import Stickers
from googlesheet import PCGoogleSheet
from logger import app_logger as logger
from settings import Setting


class StickersStorageService:
    """
    Временный сервис чтения данных из Google Sheet и загрузки их в stickers_storage.
    Источник временный, логика записи в БД — постоянная.
    """

    COLUMN_MAP = {
        "article": "Артикул",
        "name": "Название",
        # "name_en": "Название EN",
        "color": "Цвет",
        # "color_en": "Цвет EN",
        "gross_weight": "Вес брутто транспортного короба, кг",
        # "net_weight": "Вес нетто",
        "box_length": "Длина",
        "box_width": "Ширина шт",
        "box_height": "Высота",
        "items_per_box": "Кратность",
        "material": "Материал",
        # "total_boxes": "Количество коробов",
        "certification_type": "СТР/ЕАС/ничего",
        # "produced_in": "Произведено в",
        # "produced_in_en": "Произведено в EN",
        # "proforma_number": "Номер проформы",
    }

    async def get_all_data(self):
        async with Database() as connection:
            stickers_storage = Stickers(db=connection)
            return await stickers_storage.get_all_data()

    async def update_bd_from_gs(self):
        """
        Временное решение:
        читает данные из Google Sheet и синхронизирует их в stickers_storage.
        """
        logger.info("Старт обновления stickers_storage из Google Sheet")
        gs_connect = PCGoogleSheet(
            # spreadsheet=Setting().UNIT_SPREADSHEET,
            # sheet=Setting().UNIT_SPREADSHEET,
            spreadsheet="Копия Расчет поставки Китай_по обороту",
            sheet="Размеры_товаров_TEST",
            creds_json=Setting().CREEDS_FILE_NAME
        )
        all_values = gs_connect.sheet.get_all_values()

        if not all_values:
            logger.info("Google Sheet пустой. Обновление stickers_storage остановлено.")
            return

        headers = all_values[1]
        rows = all_values[2:]
        header_index = {header: idx for idx, header in enumerate(headers)}

        self._validate_required_headers(header_index)

        prepared_data: list[BoxData] = []

        for row_num, row in enumerate(rows, start=2):
            try:
                raw_data = self._extract_row_data(
                    row=row,
                    row_num=row_num,
                    header_index=header_index,
                )
                if raw_data is None:
                    continue

                box_data = BoxData.model_validate(raw_data)

                prepared_data.append(box_data)

            except ValidationError as e:
                logger.warning(f"Строка {row_num} не прошла валидацию: {e}")
            except Exception as e:
                logger.exception(f"Ошибка обработки строки {row_num}: {e}")

        if not prepared_data:
            logger.info("Нет валидных данных для загрузки в stickers_storage.")
            return

        async with Database() as connection:
            stickers_storage = Stickers(db=connection)
            print("готов шлепать в бд")
            print(prepared_data)
            await stickers_storage.upsert_data(data=prepared_data)

        logger.info("Обновление stickers_storage из Google Sheet завершено")

    def _validate_required_headers(self, header_index: dict[str, int]) -> None:
        required = [
            self.COLUMN_MAP["article"],
            self.COLUMN_MAP["name"],
            self.COLUMN_MAP["gross_weight"],
            # self.COLUMN_MAP["net_weight"],
            self.COLUMN_MAP["box_length"],
            self.COLUMN_MAP["box_width"],
            self.COLUMN_MAP["box_height"], #TODO: добавить все колонки из ТЗ
        ]

        missing = [header for header in required if header not in header_index]
        print("missing-> ", missing)
        if missing:
            raise ValueError(f"Не найдены обязательные колонки в Google Sheet: {missing}")

    def _extract_row_data(
        self,
        row: list[str],
        row_num: int,
        header_index: dict[str, int],
    ) -> dict | None:
        def get_value(column_title: str):
            idx = header_index.get(column_title)
            if idx is None or idx >= len(row):
                return None

            value = str(row[idx]).strip()
            return value or None

        article = get_value(self.COLUMN_MAP["article"])
        if not article:
            logger.warning(f"Строка {row_num}: пустой артикул, строка пропущена")
            return None

        return {
            "article": article,
            "name": get_value(self.COLUMN_MAP["name"]),
            # "name_en": get_value(self.COLUMN_MAP["name_en"]),
            "color": get_value(self.COLUMN_MAP["color"]),
            # "color_en": get_value(self.COLUMN_MAP["color_en"]),
            "gross_weight": get_value(self.COLUMN_MAP["gross_weight"]),
            # "net_weight": get_value(self.COLUMN_MAP["net_weight"]),
            "box_size": {
                "length": get_value(self.COLUMN_MAP["box_length"]),
                "width": get_value(self.COLUMN_MAP["box_width"]),
                "height": get_value(self.COLUMN_MAP["box_height"]),
            },
            "items_per_box": get_value(self.COLUMN_MAP["items_per_box"]),
            # "total_boxes": get_value(self.COLUMN_MAP["total_boxes"]),
            "certification_type": get_value(self.COLUMN_MAP["certification_type"]),
            # "produced_in": get_value(self.COLUMN_MAP["produced_in"]),
            # "produced_in_en": get_value(self.COLUMN_MAP["produced_in_en"]),
            # "proforma_number": get_value(self.COLUMN_MAP["proforma_number"]),
        }