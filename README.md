# Локальный Kafka-кластер из трёх узлов (KRaft)

Кластер Apache Kafka 3.9 из трёх узлов в режиме **KRaft**, без ZooKeeper, и веб-интерфейс Kafka UI. Всё запускается в Docker Compose.

| Сервис | Роль | Порт на хосте |
|---|---|---|
| `kafka-1` | broker + controller, node.id=1 | `localhost:29092` |
| `kafka-2` | broker + controller, node.id=2 | `localhost:29093` |
| `kafka-3` | broker + controller, node.id=3 | `localhost:29094` |
| `kafka-ui` | веб-интерфейс | http://localhost:8080 |

Каждый узел одновременно и брокер, и контроллер. Три контроллера образуют кворум Raft, поэтому кластер продолжает работать при отказе одного узла: двух голосов из трёх достаточно, чтобы выбрать лидера.

## 1. Требования

```bash
docker --version          # Docker 20+
docker compose version    # Compose v2
```

## 2. Запуск

```bash
docker compose up -d      # или: docker-compose up -d
docker compose ps         # все сервисы должны быть в статусе Up (healthy)
```

Kafka UI стартует только после того, как все три брокера прошли healthcheck.

По умолчанию используются образы `apache/kafka:3.9.0` и `provectuslabs/kafka-ui:latest` с Docker Hub. Чтобы брать их из другого registry, создайте рядом с `docker-compose.yml` файл `.env`:

```
KAFKA_IMAGE=my-registry/apache/kafka:3.9.0
KAFKA_UI_IMAGE=my-registry/provectuslabs/kafka-ui:latest
```

Остановить кластер:

```bash
docker compose down       # сохраняет данные (тома)
docker compose down -v    # удаляет и данные
```

## 3. Проверка работы кластера

**Список топиков.** Сразу после запуска он пустой, служебные топики не выводятся:

```bash
docker exec -it kafka-1 kafka-topics.sh --list --bootstrap-server kafka:9092
```

`kafka` — сетевой алиас, который есть у всех трёх брокеров, поэтому команда сработает даже при недоступности одного из них.

**Состояние кворума KRaft.** Должен быть `LeaderId` и три `CurrentVoters`:

```bash
docker exec -it kafka-1 kafka-metadata-quorum.sh --bootstrap-server kafka:9092 describe --status
```

**Брокеры кластера:**

```bash
docker exec -it kafka-1 kafka-broker-api-versions.sh --bootstrap-server kafka:9092 | grep -E '^kafka-'
```

**Логи** (не должно быть строк `ERROR`/`WARN`):

```bash
docker logs kafka-1 2>&1 | grep -E 'ERROR|WARN'
```

**Проверка отказоустойчивости:**

```bash
docker compose stop kafka-1
docker exec -it kafka-2 kafka-metadata-quorum.sh --bootstrap-server kafka:9092 describe --status   # лидер есть
docker compose start kafka-1
```

## 4. Параметры конфигурации

Образ `apache/kafka` превращает переменные окружения `KAFKA_*` в параметры `server.properties`: `KAFKA_LOG_DIRS` становится `log.dirs` и так далее.

| Переменная | Параметр | Значение | Назначение |
|---|---|---|---|
| `CLUSTER_ID` | — | `MkU3OEVBNTcwNTJENDM2Qk` | ID кластера, которым форматируется хранилище. Одинаковый на всех узлах |
| `KAFKA_NODE_ID` | `node.id` | 1 / 2 / 3 | Уникальный номер узла |
| `KAFKA_PROCESS_ROLES` | `process.roles` | `broker,controller` | Роли узла: брокер и контроллер KRaft |
| `KAFKA_CONTROLLER_QUORUM_VOTERS` | `controller.quorum.voters` | `1@kafka-1:9093,...` | Состав кворума Raft |
| `KAFKA_LISTENERS` | `listeners` | `PLAINTEXT://:9092,CONTROLLER://:9093,EXTERNAL://:19092` | Порты, которые слушает узел |
| `KAFKA_ADVERTISED_LISTENERS` | `advertised.listeners` | `PLAINTEXT://kafka-N:9092,EXTERNAL://localhost:2909X` | Адреса, которые брокер сообщает клиентам |
| `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP` | `listener.security.protocol.map` | все `PLAINTEXT` | Протокол каждого листенера, без шифрования |
| `KAFKA_CONTROLLER_LISTENER_NAMES` | `controller.listener.names` | `CONTROLLER` | Листенер для трафика контроллеров |
| `KAFKA_INTER_BROKER_LISTENER_NAME` | `inter.broker.listener.name` | `PLAINTEXT` | Листенер для обмена данными между брокерами |
| `KAFKA_LOG_DIRS` | `log.dirs` | `/var/lib/kafka/data` | Каталог с данными (журналами) партиций. Вынесен в Docker-том |
| `KAFKA_DEFAULT_REPLICATION_FACTOR` | `default.replication.factor` | 3 | Число реплик новых топиков по умолчанию |
| `KAFKA_MIN_INSYNC_REPLICAS` | `min.insync.replicas` | 2 | Минимум синхронных реплик для записи с `acks=all` |
| `KAFKA_NUM_PARTITIONS` | `num.partitions` | 3 | Число партиций новых топиков по умолчанию |
| `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR` | `offsets.topic.replication.factor` | 3 | Реплики служебного топика `__consumer_offsets` |
| `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR` | `transaction.state.log.replication.factor` | 3 | Реплики топика `__transaction_state` |
| `KAFKA_TRANSACTION_STATE_LOG_MIN_ISR` | `transaction.state.log.min.isr` | 2 | Минимум ISR для транзакционного лога |
| `KAFKA_AUTO_CREATE_TOPICS_ENABLE` | `auto.create.topics.enable` | `false` | Топики создаются только явно |
| `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS` | `group.initial.rebalance.delay.ms` | 0 | Без задержки первой ребалансировки (удобно локально) |
| `PATH` | — | + `/opt/kafka/bin` | Чтобы скрипты `kafka-*.sh` запускались без полного пути |

ZooKeeper не используется, поэтому параметра `zookeeper.connect` нет.

**Листенеры:**
- `PLAINTEXT` (9092) — внутри Docker-сети: клиенты в контейнерах, репликация между брокерами, Kafka UI.
- `CONTROLLER` (9093) — протокол Raft между контроллерами.
- `EXTERNAL` (19092 в контейнере) — подключение с хоста через `localhost:29092`/`29093`/`29094`.

Фактические значения параметров можно посмотреть так:

```bash
docker exec -it kafka-1 kafka-configs.sh --bootstrap-server kafka:9092 \
  --entity-type brokers --entity-name 1 --describe --all | grep -E 'log.dirs|listeners|process.roles'
```

## 5. Kafka UI

1. Откройте http://localhost:8080.
2. Выберите кластер **local-kraft**.
3. **Brokers** — должно быть три брокера (ID 1, 2, 3) и отмечен контроллер.
4. **Topics** — список топиков. Служебные скрыты, их включает переключатель *Show Internal Topics*.
5. В карточке брокера (**Brokers → ID → Configs**) видны все параметры конфигурации, включая `log.dirs` и `listeners`.
