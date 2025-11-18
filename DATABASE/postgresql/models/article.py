from pydantic import BaseModel


class ArticleBase(BaseModel):
    article_id: int


class BarcodeArticle(BaseModel):
    article_id: int
    barcode: str
