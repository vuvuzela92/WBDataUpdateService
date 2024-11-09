import asyncio

from service import Service


async def main():
    service = Service()
    await service.update_orders_revenue_data_all_account()
asyncio.run(main())

