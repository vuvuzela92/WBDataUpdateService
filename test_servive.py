import asyncio

from SERVICE.stickers_data import StickersStorageService



async def main():
    service = StickersStorageService()
    await service.update_bd_from_gs()


if __name__ == "__main__":
    asyncio.run(main())