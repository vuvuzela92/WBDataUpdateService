
from DATABASE.postgresql.models.stickers import BoxData
from logger import app_logger as logger


class Stickers:
    """
    Таблица public.stickers_storage
    """

    def __init__(self, db):
        self.db = db

    async def get_all_data(self) -> None:
        pass


    async def upsert_data(self, data: list[BoxData]) -> None: #TODO: добавить поля для сервиса 1Crouting! net_weight produced_in
        """
        Массовая вставка/обновление данных в stickers_storage.
        Конфликтуемся по product_id.
        """
        if not data:
            logger.info("Нет данных для записи в stickers_storage")
            return

        query = """
            INSERT INTO public.stickers_storage (
                product_id,
                name,
                items_per_box,
                box_width,
                box_length,
                box_height,
                gross_weight,
                certification_type,
                color,
                material
            )
            SELECT
                x.product_id,
                x.name,
                x.items_per_box,
                x.box_width,
                x.box_length,
                x.box_height,
                x.gross_weight,
                x.certification_type,
                x.color,
                x.material
            FROM UNNEST(
                $1::varchar[],
                $2::varchar[],
                $3::int[],
                $4::numeric[],
                $5::numeric[],
                $6::numeric[],
                $7::numeric[],
                $8::varchar[],
                $9::varchar[],
                $10::varchar[]
            ) AS x(
                product_id,
                name,
                items_per_box,
                box_width,
                box_length,
                box_height,
                gross_weight,
                certification_type,
                color,
                material
            )
            ON CONFLICT (product_id) DO UPDATE SET
                name = EXCLUDED.name,
                items_per_box = EXCLUDED.items_per_box,
                box_width = EXCLUDED.box_width,
                box_length = EXCLUDED.box_length,
                box_height = EXCLUDED.box_height,
                gross_weight = EXCLUDED.gross_weight,
                certification_type = EXCLUDED.certification_type,
                color = EXCLUDED.color,
                material = EXCLUDED.material
        """

        await self.db.execute(
            query,
            [item.article for item in data],
            [item.name for item in data],
            # [item.name_en for item in data],
            [item.items_per_box for item in data],
            # [item.total_boxes for item in data],
            [item.box_size.width for item in data],
            [item.box_size.length for item in data],
            [item.box_size.height for item in data],
            [item.gross_weight for item in data],
            [item.certification_type.value for item in data],
            [item.color for item in data],
            # [item.color_en for item in data],
            [item.material for item in data],
            # [item.produced_in for item in data],
            # [item.produced_in_en for item in data],
            # [item.proforma_number for item in data],
        )

        logger.info(f"Таблица stickers_storage полностью обновлена. Загружено строк: {len(data)}")

