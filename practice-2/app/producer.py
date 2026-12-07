"""Продюсер: отправляет сообщения в топик (push-модель) с гарантией At Least Once."""

import logging
import random
import threading
import uuid
from datetime import datetime, timezone

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.serialization import MessageField, SerializationContext, SerializationError

from . import config
from .message import Message, MessageJsonSerializer

log = logging.getLogger("MessageProducer")

USERS = [f"user-{i}" for i in range(1, 6)]


class MessageProducer:
    def __init__(self) -> None:
        self._producer = Producer({
            "bootstrap.servers": config.BOOTSTRAP_SERVERS,
            "client.id": f"producer-{config.INSTANCE_ID}",

            # --- At Least Once ---
            # acks=all: брокер-лидер подтверждает запись только после того, как её
            # получили все реплики из ISR. Вместе с min.insync.replicas=2 у топика это
            # значит, что подтверждённое сообщение лежит минимум на двух брокерах.
            "acks": "all",
            # retries: сколько раз повторить отправку при временной ошибке
            # (смена лидера, сетевой сбой, NOT_ENOUGH_REPLICAS). Повтор может дать
            # дубль — это и есть «как минимум один раз».
            "retries": 5,
            # Пауза между повторами, чтобы кластер успел, например, выбрать нового лидера.
            "retry.backoff.ms": 500,
            # Сколько всего ждать доставки (с учётом всех повторов), потом — ошибка
            # в delivery callback.
            "delivery.timeout.ms": 30000,
            # Идемпотентность отключаем явно: она убирает дубли при повторах,
            # а по заданию нужна именно семантика At Least Once.
            "enable.idempotence": False,

            # Небольшая задержка, чтобы собирать сообщения в пачки перед отправкой.
            "linger.ms": 5,
        })
        self._serializer = MessageJsonSerializer()

    def _on_delivery(self, err: KafkaError | None, msg) -> None:
        """Вызывается из poll()/flush(), когда брокер подтвердил запись или все попытки исчерпаны."""
        if err is not None:
            log.error("Не доставлено: %s (key=%s)", err, msg.key())
        else:
            log.info("Доставлено: partition=%d offset=%d key=%s",
                     msg.partition(), msg.offset(), msg.key().decode())

    def send(self, message: Message) -> None:
        try:
            value = self._serializer(message, SerializationContext(config.TOPIC, MessageField.VALUE))
        except SerializationError as e:
            log.error("Ошибка сериализации, сообщение пропущено: %s", e)
            return

        log.info("Отправка: %s", message)
        try:
            # produce() асинхронный: кладёт сообщение в буфер и сразу возвращается.
            # Ключ user_id: сообщения одного пользователя попадают в одну партицию.
            self._producer.produce(
                config.TOPIC,
                key=message.user_id.encode(),
                value=value,
                on_delivery=self._on_delivery,
            )
        except BufferError:
            # Локальный буфер переполнен: даём отправиться накопленному и пробуем ещё раз.
            log.warning("Буфер продюсера заполнен, ждём")
            self._producer.poll(1)
            self._producer.produce(config.TOPIC, key=message.user_id.encode(),
                                   value=value, on_delivery=self._on_delivery)
        except KafkaException as e:
            log.error("Ошибка отправки: %s", e)

        # poll(0) обслуживает delivery callbacks, не блокируя цикл.
        self._producer.poll(0)

    def run(self, stop: threading.Event) -> None:
        log.info("Продюсер запущен, топик %s", config.TOPIC)
        seq = 0
        try:
            while not stop.is_set():
                seq += 1
                try:
                    self.send(Message(
                        message_id=str(uuid.uuid4()),
                        producer_id=config.INSTANCE_ID,
                        seq=seq,
                        user_id=random.choice(USERS),
                        text=f"Сообщение #{seq}",
                        created_at=datetime.now(timezone.utc).isoformat(),
                    ))
                except Exception:
                    # Ошибка — в лог, продюсер продолжает работать.
                    log.exception("Ошибка при отправке сообщения #%d", seq)
                stop.wait(config.PRODUCE_INTERVAL_SEC)
        finally:
            # Как с любым io-потоком: перед выходом дожидаемся отправки буфера.
            remaining = self._producer.flush(10)
            log.info("Продюсер остановлен, не отправлено: %d", remaining)
