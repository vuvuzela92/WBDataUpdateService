import time
from settings import settings
import requests


def telegram(message):
    chat_id = settings.TELEGRAM_CHAT_ID
    token = settings.TELEGRAM_TOKEN
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    if len(message) < 4095:
        params = {"chat_id": f"{chat_id}", "text": message}
        requests.get(url, params=params)

    else:
        for n, x in enumerate(range(0, len(message), 4095), 1):
            m = message[x:x + 4095]
            params = {"chat_id": f"{chat_id}", "text": m}
            requests.get(url, params=params)
            time.sleep(2)
