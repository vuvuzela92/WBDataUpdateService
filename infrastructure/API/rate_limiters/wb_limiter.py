from .rate_limiter import RateLimitConfig, RateLimiter
from logger import get_logger


logger = get_logger()


class _GlobalWBRateLimiter:
    """Глобальный менеджер рейт-лимитеров по аккаунтам WB."""

    def __init__(self):
        self._content_rate_limiters: dict[str, RateLimiter] = {}
        self._active_accounts = {}

    def set_active_accounts(self, accounts: list[str]):
        """Добавить аккаунты, доступные для работы с WB."""
        self._active_accounts = {acc.capitalize() for acc in accounts}

    def get_content_rate_limiter(self, account_name: str) -> RateLimiter:
        """Получить рейт-лимитер для эндпоинтов категории Контент"""
        account = account_name.capitalize()
        logger.debug(f"Получение рейт-лимитера к категории Контент Wildberries [{account}]...")

        if account not in self._active_accounts:
            raise ValueError(f"Аккаунт {account} не найден среди активных аккаунтов.")

        if account not in self._content_rate_limiters:
            rate_limit_config = RateLimitConfig(
                base_interval=0.6,
                endpoint_overrides={}
            )
            self._content_rate_limiters[account] = RateLimiter(limiter_name=f"{account}-wb-content", config=rate_limit_config)

        return self._content_rate_limiters[account]

global_wb_rate_limiter = _GlobalWBRateLimiter()
