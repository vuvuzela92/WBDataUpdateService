from typing import Optional

from pydantic import BaseModel, Field


class ProductWBGroup(BaseModel):
    """
    Базовая информация о товаре.
    """
    product_id: str = Field(..., description="Артикул товара")
    wb_group_id: Optional[int] = Field(None, description="ID объединенной группы")
