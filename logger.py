import os
import inspect
import datetime
from loguru import logger
from functools import wraps

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
LOG_DIR = os.path.join(BASE_DIR, "logging")

os.makedirs(LOG_DIR, exist_ok=True)


def get_logger():
    frame = inspect.stack()[1]
    module_name = os.path.splitext(os.path.basename(frame.filename))[0]

    log_file = os.path.join(LOG_DIR, f"{module_name}.log")
    logger.add(
        log_file,
        format="{time:YYYY-MM-DD HH:mm:ss} | {level} | {message}",
        rotation="10 MB",
        compression="zip",
        level="DEBUG",
        enqueue=True,
    )
    return logger


def log_job(func):
    @wraps(func)
    async def wrapper(*args, **kwargs):
        job_name = func.__name__
        timestamp = datetime.datetime.now().strftime("%Y-%m-%d")
        job_file = __file__
        log_filename = os.path.join(LOG_DIR, f"{job_name}_{timestamp}.log")
        sink_id = logger.add(log_filename,
                             format="{time:YYYY-MM-DD at HH:mm:ss} | {level} | {name}:{function}:{line} - {message}",
                             level="INFO")

        logger.info(f"Начало выполнения задачи '{job_name}' в файле {job_file} (время: {timestamp})")
        try:
            result = await func(*args, **kwargs)
            logger.info(f"Задача '{job_name}' завершена успешно")
            return result
        except Exception as e:
            logger.exception(f"Ошибка в задаче '{job_name}': {e}")
            raise
        finally:
            logger.remove(sink_id)

    return wrapper
