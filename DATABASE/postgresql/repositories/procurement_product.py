from DATABASE.postgresql.models.procurement_product import (
    ProcurementProductCertificationType,
    ProcurementProductSheetRow,
)
from logger import app_logger as logger


class ProcurementProductRepository:
    """
    Репозиторий для записи данных товаров закупщиков в public.stickers_storage.
    """

    def __init__(self, db):
        self.db = db

    async def upsert_products(self, products: list[ProcurementProductSheetRow]) -> None:
        """
        Массово вставляет или обновляет товары в public.stickers_storage.
        """

        if not products:
            logger.info("Нет данных для записи в public.stickers_storage.")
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
            VALUES (
                $1,
                $2,
                $3,
                $4,
                $5,
                $6,
                $7,
                $8,
                $9,
                $10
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

        await self.db.executemany(
            query,
            [
                (
                    product.product_id,
                    product.title,
                    product.items_per_box,
                    product.width,
                    product.length,
                    product.height,
                    product.gross_weight,
                    self._get_certification_type(product),
                    product.color,
                    product.material,
                )
                for product in products
            ],
        )

        logger.info(
            f"Данные public.stickers_storage обновлены. "
            f"Количество строк: {len(products)}."
        )

    @staticmethod
    def _get_certification_type(
        product: ProcurementProductSheetRow,
    ) -> ProcurementProductCertificationType:
        """
        Возвращает значение сертификации для NOT NULL колонки certification_type.
        """

        if product.certification_type is None:
            return ProcurementProductCertificationType.NONE

        return product.certification_type
