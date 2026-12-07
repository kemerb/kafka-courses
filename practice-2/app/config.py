"""Общие настройки, читаются из переменных окружения."""

import logging
import os
import socket

BOOTSTRAP_SERVERS = os.getenv("BOOTSTRAP_SERVERS", "localhost:29092,localhost:29093,localhost:29094")
TOPIC = os.getenv("TOPIC", "my-topic")

# Уникальный group.id для каждого типа консьюмера: так обе группы
# независимо читают ВСЕ сообщения топика, каждая со своими оффсетами.
SINGLE_GROUP_ID = os.getenv("SINGLE_GROUP_ID", "single-message-consumer")
BATCH_GROUP_ID = os.getenv("BATCH_GROUP_ID", "batch-message-consumer")

PRODUCE_INTERVAL_SEC = float(os.getenv("PRODUCE_INTERVAL_SEC", "0.5"))
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "10"))

# Имя экземпляра приложения: в Docker это id контейнера, по нему видно,
# какая из двух реплик что напечатала.
INSTANCE_ID = os.getenv("HOSTNAME", socket.gethostname())


def setup_logging() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format=f"%(asctime)s [{INSTANCE_ID}] %(levelname)-5s %(name)-22s %(message)s",
    )
