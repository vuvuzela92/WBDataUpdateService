import datetime

from pydantic import BaseModel

class BannedProducts(BaseModel):
    """Схема продуктов в бане"""
    brand: str
    nmId: int
    title: str
    vendorCode: str
    reason: str

class BannedProductsResponse(BaseModel):
    """Схема ответа от WB по продуктам в бане"""
    report: list[BannedProducts]

class BannedProductsWithDate(BannedProducts):
    """Схема продуктов в бане с датой"""
    created_at: datetime.date

class BannedProductDB(BaseModel):
    brand: str
    wb_account: str
    nm_id: int
    title: str
    vendor_code: str
    reason: str
    created_at: datetime.date
