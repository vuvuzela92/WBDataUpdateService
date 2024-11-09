from datetime import date, datetime
from dataclasses import dataclass


@dataclass
class OrdersRevenues:
    id: int
    article_id: int
    date: date
    orders_sum_rub: int
    orders_count: int
    open_card_count: int
    add_to_cart_count: int
    buyouts_count: int
    buyouts_sum_rub: int
    cancel_count: int
    cancel_sum_rub: int
    created_at: datetime
