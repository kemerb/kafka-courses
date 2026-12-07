"""Модель сообщения и JSON-сериализация/десериализация."""

import json
from dataclasses import asdict, dataclass, fields

from confluent_kafka.serialization import (
    Deserializer,
    SerializationContext,
    SerializationError,
    Serializer,
)


@dataclass
class Message:
    """Сообщение, которое продюсер отправляет в топик."""

    message_id: str   # уникальный UUID — помогает заметить дубли при at-least-once
    producer_id: str  # hostname экземпляра продюсера (контейнера)
    seq: int          # порядковый номер сообщения у этого продюсера
    user_id: str      # ключ партицирования: сообщения одного пользователя идут в одну партицию
    text: str
    created_at: str   # время создания в ISO 8601 (UTC)


_REQUIRED_FIELDS = {f.name for f in fields(Message)}


class MessageJsonSerializer(Serializer):
    """Message -> JSON -> bytes (UTF-8)."""

    def __call__(self, obj: Message, ctx: SerializationContext | None = None) -> bytes:
        if not isinstance(obj, Message):
            raise SerializationError(f"ожидался Message, получен {type(obj).__name__}")
        try:
            return json.dumps(asdict(obj), ensure_ascii=False).encode("utf-8")
        except (TypeError, ValueError) as e:
            raise SerializationError(f"не удалось сериализовать {obj!r}: {e}") from e


class MessageJsonDeserializer(Deserializer):
    """bytes (UTF-8) -> JSON -> Message. Проверяет, что все поля на месте."""

    def __call__(self, value: bytes | None, ctx: SerializationContext | None = None) -> Message:
        if value is None:
            raise SerializationError("пустое значение (tombstone)")
        try:
            data = json.loads(value.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as e:
            raise SerializationError(f"невалидный JSON: {value[:100]!r}: {e}") from e

        if not isinstance(data, dict):
            raise SerializationError(f"ожидался JSON-объект, получен {type(data).__name__}")
        missing = _REQUIRED_FIELDS - data.keys()
        if missing:
            raise SerializationError(f"нет обязательных полей: {sorted(missing)}")

        return Message(**{k: data[k] for k in _REQUIRED_FIELDS})
