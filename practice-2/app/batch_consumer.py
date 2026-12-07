"""BatchMessageConsumer: читает пачками минимум по BATCH_SIZE сообщений, коммитит вручную раз на пачку."""

import logging
import threading

from confluent_kafka import Consumer, KafkaException
from confluent_kafka.serialization import MessageField, SerializationContext, SerializationError

from . import config
from .message import Message, MessageJsonDeserializer

log = logging.getLogger("BatchMessageConsumer")


class BatchMessageConsumer:
    def __init__(self) -> None:
        self._consumer = Consumer({
            "bootstrap.servers": config.BOOTSTRAP_SERVERS,
            "client.id": f"batch-{config.INSTANCE_ID}",
            # Своя группа, отличная от SingleMessageConsumer: читает те же сообщения.
            "group.id": config.BATCH_GROUP_ID,
            "auto.offset.reset": "earliest",
            # Автокоммит выключен: оффсет фиксируем сами через commit()
            # только после обработки всей пачки.
            "enable.auto.commit": False,
            # fetch.min.bytes: брокер не отвечает на fetch-запрос, пока не накопит
            # столько байт. Одно наше сообщение ~250 байт, 10 сообщений ~2.5 КБ.
            "fetch.min.bytes": 2500,
            # fetch.wait.max.ms (в Java-клиенте — fetch.max.wait.ms): максимум сколько
            # брокер ждёт накопления fetch.min.bytes, потом отвечает тем, что есть.
            "fetch.wait.max.ms": 5000,
            # Обработка пачки может занять время — не даём группе посчитать нас мёртвыми.
            "session.timeout.ms": 10000,
            "max.poll.interval.ms": 300000,
        })
        self._deserializer = MessageJsonDeserializer()

    def _poll_batch(self, stop: threading.Event) -> list:
        """Набирает минимум BATCH_SIZE сообщений.

        consume() (аналог poll() для пачки в confluent-kafka) возвращает «до N» сообщений,
        поэтому добираем, пока не наберётся нужное количество.
        """
        batch = []
        while len(batch) < config.BATCH_SIZE and not stop.is_set():
            batch.extend(self._consumer.consume(num_messages=config.BATCH_SIZE, timeout=1.0))
        return batch

    def process(self, message: Message) -> None:
        log.info("Получено: %s", message)

    def run(self, stop: threading.Event) -> None:
        self._consumer.subscribe([config.TOPIC])
        log.info("Подписан на %s, группа %s, пачка от %d сообщений",
                 config.TOPIC, config.BATCH_GROUP_ID, config.BATCH_SIZE)
        try:
            while not stop.is_set():
                try:
                    batch = self._poll_batch(stop)
                    if not batch:
                        continue
                    log.info("Пачка: %d сообщений", len(batch))

                    for msg in batch:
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

                    # Один синхронный коммит на всю пачку: сохраняет оффсеты,
                    # следующие за последними прочитанными сообщениями.
                    # Если упадём до коммита — пачка придёт повторно (at least once).
                    self._consumer.commit(asynchronous=False)
                    log.info("Оффсеты закоммичены после пачки из %d сообщений", len(batch))
                except KafkaException as e:
                    log.error("Ошибка Kafka (например, коммит во время ребалансировки): %s", e)
                except Exception:
                    log.exception("Ошибка обработки пачки")
        finally:
            self._consumer.close()
            log.info("Консьюмер остановлен")
