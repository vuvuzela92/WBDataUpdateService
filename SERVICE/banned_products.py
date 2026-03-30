from APIWildberries.analytics import AnalyticsWB
from DATABASE.database import Database
from DATABASE.postgresql.repositories.banned_products import BannedProductsRepository
from settings import get_wb_tokens
from logger import get_logger

logger = get_logger()


class BannedProductsService:
    @classmethod
    async def update_banned_products(cls):
        """Обновление информации по заблокированным карточкам товаров."""
        logger.info("Обновление данных по заблокированным карточкам...")
        try:
            banned_data, actual_nm_ids = await cls.get_all_banned_products()

            async with Database() as conn:
                async with conn.transaction():
                    await cls.update_banned_products_to_db(conn, banned_data)
                    all_banns = await cls.get_banned_products_on_db(conn)
                    unactual_nm_ids = [item.nm_id for item in all_banns if item.nm_id not in actual_nm_ids]
                    await cls.delete_old_banned_products_from_db(conn, unactual_nm_ids)
        except Exception as e:
            logger.exception(f"Необработанное исключение во время обновления данных по заблокированным карточкам: {e}")
            raise

        logger.info("Обновление данных по заблокированным карточкам завершено")

    @staticmethod
    async def get_all_banned_products() -> tuple[list[tuple], set[int]]:
        logger.info("Получение данных по заблокированным карточкам с WB...")
        data = []
        all_nm_ids = set()
        tokens = await get_wb_tokens()

        for k, v in tokens.items():
            unit = AnalyticsWB(v)
            response = await unit.get_banned_products()

            if response is not None:
                nm_ids = set()

                for item in response.report:
                    nm_ids.add(item.nmId)
                    data.append((k, item.brand, item.nmId, item.title, item.vendorCode, item.reason))
                
                all_nm_ids.update(nm_ids)

        return data, all_nm_ids

    @staticmethod
    async def update_banned_products_to_db(conn, data):
        """Создать в БД заблокированные товары"""
        logger.info("Обновляем данные в таблице banned_products...")
        repo = BannedProductsRepository(conn)
        await repo.update_banned_products(data)

    @staticmethod
    async def get_banned_products_on_db(conn):
        logger.info("Получаем все забаненные продукты из БД...")
        repo = BannedProductsRepository(conn)
        return await repo.get_banned_products()

    @staticmethod
    async def delete_old_banned_products_from_db(conn, nm_ids):
        """Удалить в БД неактуальные заблокированные товары"""
        logger.info("Удаляем неактаульные данные в таблице banned_products...")
        repo = BannedProductsRepository(conn)
        await repo.delete_banned_product(nm_ids)
