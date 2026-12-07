"""SingleMessageConsumer: читает по одному сообщению, оффсеты коммитятся автоматически."""

import logging
import threading

from confluent_kafka import Consumer
from confluent_kafka.serialization import MessageField, SerializationContext, SerializationError

from . import config
from .message import Message, MessageJsonDeserializer

log = logging.getLogger("SingleMessageConsumer")


class SingleMessageConsumer:
    def __init__(self) -> None:
        self._consumer = Consumer({
            "bootstrap.servers": config.BOOTSTRAP_SERVERS,
            "client.id": f"single-{config.INSTANCE_ID}",
            # Своя группа: читает все сообщения топика независимо от BatchMessageConsumer.
            # Два экземпляра приложения = два консьюмера в группе, партиции делятся между ними.
            "group.id": config.SINGLE_GROUP_ID,
            # Если у группы ещё нет сохранённого оффсета — читать с начала топика.
            "auto.offset.reset": "earliest",
            # Автокоммит: клиент сам в фоне сохраняет оффсеты прочитанных сообщений.
            "enable.auto.commit": True,
            # Как часто автокоммит отправляет оффсеты брокеру.
            "auto.commit.interval.ms": 1000,
            # Если за это время от консьюмера не было heartbeat, группа считает
            # его упавшим и отдаёт его партиции другим участникам.
            "session.timeout.ms": 10000,
        })
        self._deserializer = MessageJsonDeserializer()

    def process(self, message: Message) -> None:
        log.info("Получено: %s", message)

    def run(self, stop: threading.Event) -> None:
        self._consumer.subscribe([config.TOPIC])
        log.info("Подписан на %s, группа %s", config.TOPIC, config.SINGLE_GROUP_ID)
        try:
            while not stop.is_set():
                try:
                    # poll() возвращает ровно одно сообщение (или None по таймауту).
                    msg = self._consumer.poll(1.0)
                    if msg is None:
                        continue
                    if msg.error():
                        log.error("Ошибка Kafka: %s", msg.error())
                        continue

                    try:
                        message = self._deserializer(
                            msg.value(), SerializationContext(msg.topic(), MessageField.VALUE))
                    except SerializationError as e:
                        log.error("Ошибка десериализации (partition=%d offset=%d), пропускаем: %s",
                                  msg.partition(), msg.offset(), e)
                        continue

                    self.process(message)
                except Exception:
                    # Любая ошибка — в лог, консьюмер продолжает работать.
                    log.exception("Ошибка обработки сообщения")
        finally:
            # close() делает финальный автокоммит и сразу выходит из группы,
            # чтобы партиции быстрее перешли другому консьюмеру.
            self._consumer.close()
            log.info("Консьюмер остановлен")
