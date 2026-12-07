# Практическая работа 2: продюсер и консьюмеры на Python

Приложение на Python ([confluent-kafka](https://github.com/confluentinc/confluent-kafka-python)) из одного продюсера и двух консьюмеров. Оно работает с топиком `my-topic` (3 партиции, 2 реплики) в кластере из трёх брокеров KRaft из практической работы 1. Приложение запускается в двух экземплярах.

## Структура

```
practice-2/
├── app/
│   ├── config.py           # настройки из переменных окружения, логирование
│   ├── message.py          # класс Message + JSON-сериализатор/десериализатор
│   ├── producer.py         # MessageProducer
│   ├── single_consumer.py  # SingleMessageConsumer
│   ├── batch_consumer.py   # BatchMessageConsumer
│   └── main.py             # точка входа: запускает все три компонента в потоках
├── Dockerfile
├── docker-compose.yml      # кластер (подключается из ../docker-compose.yml) + приложение ×2
├── requirements.txt
└── topic.txt               # команда создания топика и вывод --describe
```

## Классы

### `Message` и сериализация ([message.py](app/message.py))
`Message` — dataclass с полями `message_id` (UUID), `producer_id` (имя контейнера-отправителя), `seq`, `user_id`, `text` и `created_at`.

- `MessageJsonSerializer` превращает `Message` в JSON, а затем в байты UTF-8.
- `MessageJsonDeserializer` превращает байты в JSON, а затем в `Message`. Он проверяет, что JSON валиден и в нём есть все поля.

Оба класса наследуются от `Serializer`/`Deserializer` из `confluent_kafka.serialization` и при ошибке выбрасывают `SerializationError`. Продюсер и консьюмеры перехватывают это исключение, пишут ошибку в лог и продолжают работу.

### `MessageProducer` ([producer.py](app/producer.py))
Каждые `PRODUCE_INTERVAL_SEC` секунд создаёт `Message`, сериализует его, выводит в консоль (`Отправка: ...`) и асинхронно отправляет через `produce()` (push-модель). Результат доставки приходит в callback (`Доставлено: partition=… offset=…` или `Не доставлено`). При остановке вызывается `flush()`, чтобы не потерять сообщения из буфера.

Ключ сообщения — `user_id`, поэтому все сообщения одного пользователя попадают в одну партицию.

**Гарантия At Least Once:**

| Параметр | Значение | Зачем |
|---|---|---|
| `acks` | `all` | Лидер подтверждает запись, только когда её получили все реплики из ISR. При `min.insync.replicas=2` подтверждённое сообщение лежит на двух брокерах |
| `retries` | `5` | Повторная отправка при временных ошибках (смена лидера, сеть) |
| `retry.backoff.ms` | `500` | Пауза между повторами |
| `delivery.timeout.ms` | `30000` | Общий лимит на доставку с учётом повторов |
| `enable.idempotence` | `false` | Повторы могут создать дубль. Это и есть «как минимум один раз» |

### `SingleMessageConsumer` ([single_consumer.py](app/single_consumer.py))
Группа `single-message-consumer`. Вызывает `poll(1.0)` и получает **одно** сообщение за раз. Десериализует сообщение и выводит в консоль (`Получено: ...`). Оффсеты коммитятся **автоматически**: `enable.auto.commit=true`, `auto.commit.interval.ms=1000`.

### `BatchMessageConsumer` ([batch_consumer.py](app/batch_consumer.py))
Группа `batch-message-consumer`. Получает сообщения пачкой через `consume(num_messages=10)` (в confluent-kafka это аналог `poll()` для пачки) и набирает **минимум 10** сообщений. Затем обрабатывает их в цикле и **один раз** вызывает `consumer.commit(asynchronous=False)`. Автокоммит выключен: `enable.auto.commit=false`.

Чтобы брокер сам отдавал сообщения крупными порциями:
- `fetch.min.bytes=2500` — брокер ждёт, пока накопится около 2,5 КБ (примерно 10 сообщений);
- `fetch.wait.max.ms=5000` — но не дольше 5 секунд. В librdkafka параметр называется так, в Java-клиенте — `fetch.max.wait.ms`.

Если консьюмер упадёт до коммита, пачка будет прочитана повторно (at least once).

### Общее для консьюмеров
- У каждого типа консьюмера свой `group.id`, поэтому **обе группы читают все сообщения топика** независимо друг от друга.
- Приложение запущено в двух экземплярах, значит, в каждой группе два консьюмера, и 3 партиции делятся между ними (2 + 1).
- `auto.offset.reset=earliest`: новая группа читает топик с начала.
- Ошибки Kafka, десериализации и обработки пишутся в лог, цикл чтения продолжается.

## Запуск

Нужны Docker и Docker Compose v2.20+ (используется `include`).

```bash
cd practice-2

# 1. Поднять кластер (3 брокера + Kafka UI)
docker compose up -d --wait kafka-1 kafka-2 kafka-3 kafka-ui

# 2. Создать топик (команда есть и в topic.txt)
docker exec kafka-1 kafka-topics.sh --create --topic my-topic \
  --partitions 3 --replication-factor 2 --bootstrap-server kafka:9092

# 3. Собрать и запустить приложение в двух экземплярах (deploy.replicas: 2)
docker compose up -d --build app
```

Если нужен другой базовый образ или зеркало PyPI, создайте рядом с compose-файлом `.env`:
```
PYTHON_IMAGE=python:3.12-slim
PIP_INDEX_URL=https://pypi.org/simple
```

Остановка: `docker compose down` (с удалением данных — `docker compose down -v`).

## Проверка

**1. Запущено два экземпляра приложения:**
```bash
docker compose ps app
```

**2. Продюсер отправляет, а консьюмеры получают сообщения.** В каждой строке лога в скобках указано имя контейнера:
```bash
docker compose logs -f app
```
Ожидаемые строки:
```
MessageProducer        Отправка: Message(message_id='3d66…', producer_id='e6d5e1fcd18a', seq=2, ...)
MessageProducer        Доставлено: partition=1 offset=1 key=user-2
SingleMessageConsumer  Получено: Message(message_id='3d66…', ...)
BatchMessageConsumer   Пачка: 10 сообщений
BatchMessageConsumer   Получено: Message(message_id='3d66…', ...)
BatchMessageConsumer   Оффсеты закоммичены после пачки из 10 сообщений
```

**3. Обе группы читают одни и те же сообщения.** Возьмите любой `message_id` из лога и найдите его. Он встретится у обоих типов консьюмеров:
```bash
docker compose logs app | grep <message_id>
```

**4. Пачки не меньше 10 сообщений:**
```bash
docker compose logs app | grep 'Пачка:'
```

**5. Распределение партиций в группах.** В каждой группе должно быть два CLIENT-ID (по одному на экземпляр):
```bash
docker exec kafka-1 kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
  --describe --group single-message-consumer
docker exec kafka-1 kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
  --describe --group batch-message-consumer
```

**6. Ошибка десериализации не останавливает консьюмеров.** Отправьте «битые» сообщения:
```bash
echo 'not a json {' | docker exec -i kafka-1 kafka-console-producer.sh --bootstrap-server kafka:9092 --topic my-topic
echo '{"foo": 1}'   | docker exec -i kafka-1 kafka-console-producer.sh --bootstrap-server kafka:9092 --topic my-topic
docker compose logs app | grep 'десериализации'
```
Оба консьюмера запишут `ERROR ... Ошибка десериализации ..., пропускаем` и продолжат читать: новые `Получено:` будут появляться дальше.

**7. Kafka UI.** На http://localhost:8080 в разделе **Topics → my-topic** видны сообщения и партиции, в **Consumers** — обе группы и их lag.

**8. At Least Once при отказе брокера (по желанию):**
```bash
docker compose stop kafka-3
docker compose logs -f app | grep -E 'Доставлено|Не доставлено'
docker compose start kafka-3
```
У топика `replication.factor=2` и `min.insync.replicas=2`. При отказе брокера в партициях с его репликой остаётся одна запись в ISR. Брокер отвечает `NOT_ENOUGH_REPLICAS`, и продюсер повторяет отправку (`retries=5` с паузой 500 мс). Если брокер не вернулся за это время, в логе будет `Не доставлено` — продюсер **знает**, что сообщение не записано, и не считает его отправленным. Сообщения в партиции, где оба брокера живы, доставляются как обычно. Это осознанный выбор в пользу надёжности, а не доступности.
