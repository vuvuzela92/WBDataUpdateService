from dataclasses import dataclass
from datetime import datetime, date


@dataclass
class AccurateNetProfitData:
    id: int
    article_id: int
    net_profit: int
    orders: int
    time: str
    date: str
    sum_net_profit: int
