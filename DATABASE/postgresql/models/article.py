from typing import Optional

from pydantic import BaseModel


class ArticleBase(BaseModel):
    article_id: int


class BarcodeArticle(BaseModel):
    article_id: int
    barcode: str


class ArticleUpdate(ArticleBase):
    account: str
    vendor_code: str
    local_vendor_code: Optional[str]
