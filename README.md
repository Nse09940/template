# TripGo

TripGo создаёт и завершает поездки, записывает координаты водителя и
возвращает маршрут из PostgreSQL. В лабораторной № 4 поездками можно управлять
по HTTP и gRPC. Kafka принимает команды на создание поездки и публикует
события о её завершении.

## Запуск

Понадобятся Go 1.26 или новее, GNU Make, Docker и
[`tripgoctl`](https://github.com/course-go-autumn-2026/course-infra).
Для проверок ниже нужны `grpcurl` и `rpk`. Команды `rpk` для вашего окружения
показывает `tripgoctl connect`.

```bash
tripgoctl cluster start
tripgoctl environment start
tripgoctl connect
make migrate
make run
```

`tripgoctl` поднимает PostgreSQL, Push Service, Redpanda и телеметрию, затем
записывает адреса в `.env`. Make загружает `.env.example`, затем `.env`.
Значения окружения shell и аргументы командной строки Make имеют приоритет.

| Переменная | Значение в примере | Назначение |
|---|---|---|
| `HTTP_ADDR` | `:8080` | HTTP-сервер |
| `GRPC_ADDR` | `:9091` | gRPC-сервер |
| `DATABASE_URL` | Из `.env` окружения | PostgreSQL |
| `PUSH_GRPC_ADDR` | Из `.env` окружения | gRPC-адрес Push Service |
| `PUSH_REQUEST_TIMEOUT` | `1s` | Таймаут отправки одного запроса на пуш |
| `BROKER_BROKERS` | Из `.env` окружения | Адреса брокеров через запятую |
| `BROKER_REQUEST_TIMEOUT` | `2s` | Бюджет записи в Kafka, коммита оффсетов и чтения лага |
| `TRIP_EVENTS_TOPIC` | `trip.events.v1` | События о завершении поездок |
| `TRIP_COMMANDS_TOPIC` | `trip.commands.v1` | Входящие команды на создание поездок |
| `TRIP_COMMANDS_DLQ_TOPIC` | `trip.commands.v1.dlq` | Необработанные команды |
| `CONSUMER_GROUP` | `trip-service` | Группа потребителей команд |
| `CONSUMER_WORKERS` | `4` | Максимум записей за чтение и верхняя граница числа параллельных обработчиков |
| `POSITION_CHECK_INTERVAL` | `30s` | Период поиска поездок с устаревшей координатой |
| `POSITION_STALE_AFTER` | `60s` | Время, после которого требуется новая координата |
| `POSITION_WORKERS` | `4` | Число воркеров отправки пушей |
| `POSITION_QUEUE_SIZE` | `100` | Вместимость очереди пушей |
| `POSITION_STREAM_BUFFER` | `32` | Число ожидающих отправки точек в буфере подписчика |
| `POSITION_STREAM_DRAIN_TIMEOUT` | `1s` | Сколько ждать отправки накопленных точек при завершении поездки |
| `SHUTDOWN_TIMEOUT` | `10s` | Общий бюджет остановки |

Остальные параметры PostgreSQL, HTTP и OpenTelemetry перечислены в
[`.env.example`](.env.example). Гейтвей пушей использует одно gRPC-соединение
на весь процесс. Настройки опроса относятся к тому же пулу воркеров ЛР № 3.
Окружение курса использует gRPC без TLS на локальной сети.

## HTTP и gRPC

Оба транспорта вызывают одни и те же сценарии. В gRPC включены health check и
reflection. HTTP-маршруты описаны в [OpenAPI](contracts/openapi/trip-service.openapi.yaml),
gRPC-методы — в [protobuf](contracts/proto/trip/v1/trip_service.proto).

| HTTP | Метод `tripgo.trip.v1.TripService` | Операция |
|---|---|---|
| `POST /api/v1/trips` | `CreateTrip` | Создать поездку |
| `GET /api/v1/trips/{tripId}` | `GetTrip` | Получить поездку |
| `POST /api/v1/trips/{tripId}/finish` | `FinishTrip` | Завершить поездку |
| `POST /api/v1/trips/{tripId}/positions` | `AddPosition` | Сохранить координату активной поездки |
| `GET /api/v1/trips/{tripId}/positions` | `ListPositions` | Получить маршрут по `recorded_at`, затем по `id` |
| — | `WatchTripPositions` | Подписаться на новые точки активной поездки |
| `GET /health`, `GET /ready` | `grpc.health.v1.Health/Check` | Проверить процесс и доступность транспорта. HTTP `/ready` также проверяет PostgreSQL |

Для идемпотентного создания HTTP принимает заголовок `Idempotency-Key`, а gRPC
поле `idempotency_key`. Повтор с тем же ключом и телом возвращает исходную
поездку в пределах 24 часов. В `ListPositions` параметры `from` и `to` задают
включительные границы по времени записи, `limit` ограничивает число точек.
Нулевой `limit` означает полный маршрут в заданном интервале.

| Доменная ошибка | gRPC | HTTP |
|---|---|---|
| Ошибка валидации | `INVALID_ARGUMENT` | `400` |
| `ErrTripNotFound` | `NOT_FOUND` | `404` |
| `ErrTripCompleted` | `FAILED_PRECONDITION` | `409` |
| `ErrDriverBusy` | `ALREADY_EXISTS` | `409` |
| `ErrIdempotencyConflict` | `ALREADY_EXISTS` | `409` |
| Внутренняя ошибка | `INTERNAL` | `500` |

```bash
grpcurl -plaintext localhost:9091 list
grpcurl -plaintext -d '{"service":"tripgo.trip.v1.TripService"}' \
  localhost:9091 grpc.health.v1.Health/Check

trip_json='{
  "user_id": "5cb72c04-7650-45c9-a79b-bcdba0631e0c",
  "driver_id": "8860b315-ec86-42eb-a17c-7c163d721ff5",
  "start_point": {"latitude": 59.9398, "longitude": 30.3146},
  "end_point": {"latitude": 59.9290, "longitude": 30.3626},
  "price": 1450
}'
grpcurl -plaintext -d "$trip_json" localhost:9091 tripgo.trip.v1.TripService/CreateTrip

# Подставьте id из ответа в TRIP_ID.
curl -fsS "http://localhost:8080/api/v1/trips/$TRIP_ID"
grpcurl -plaintext -d "{\"trip_id\":\"$TRIP_ID\"}" \
  localhost:9091 tripgo.trip.v1.TripService/GetTrip
curl -fsS -X POST "http://localhost:8080/api/v1/trips/$TRIP_ID/finish"
```

### Подписка на координаты

Откройте поток для активной поездки в одном терминале.

```bash
grpcurl -plaintext -d "{\"trip_id\":\"$TRIP_ID\"}" \
  localhost:9091 tripgo.trip.v1.TripService/WatchTripPositions
```

В другом терминале отправьте координату и завершите поездку.

```bash
recorded_at=$(date -u +%FT%TZ)
curl -fsS -X POST "http://localhost:8080/api/v1/trips/$TRIP_ID/positions" \
  -H 'Content-Type: application/json' \
  -d "{\"coordinates\":{\"latitude\":59.935,\"longitude\":30.335},\"recorded_at\":\"$recorded_at\"}"
curl -fsS -X POST "http://localhost:8080/api/v1/trips/$TRIP_ID/finish"
```

Подписка передаёт новые точки после успешного коммита, в том числе при записи
через `AddPosition`. Историю возвращает `ListPositions`. Для каждой подписки
есть отдельный буфер. При переполнении сервер завершает этот RPC с
`RESOURCE_EXHAUSTED`, и остальные подписчики продолжают получать точки.
При завершении поездки сервер отправляет накопленные точки в пределах
`POSITION_STREAM_DRAIN_TIMEOUT` и закрывает поток. При отмене запроса сервер
освобождает подписку, при выключении сервиса завершает оставшиеся потоки с
`UNAVAILABLE` перед graceful shutdown. Для отсутствующей поездки подписка
возвращает `NOT_FOUND`, для завершённой — `FAILED_PRECONDITION`.

Подписки хранятся в памяти процесса. Запись и подписка должны попадать
в один экземпляр TripGo.

## Kafka

| Топик | Ключ | Тело и заголовки |
|---|---|---|
| `trip.events.v1` | `trip_id` | JSON-событие `TripCompletedEvent`. Заголовки `event_type=trip.completed`, `event_id` и `content-type=application/json` |
| `trip.commands.v1` | `driver_id` | JSON-команда `CreateTripCommand`, `content-type=application/json` |
| `trip.commands.v1.dlq` | Исходный ключ | Исходные байты сообщения и прикладные заголовки, плюс `dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`, `dlq.original_offset`, `dlq.occurred_at` |

В Kafka и gRPC передаётся контекст W3C TraceContext. Схемы и пример JSON-команды
для отправки через Redpanda Console есть в [контрактах событий](contracts/events/README.md).
Для ручной проверки отправьте валидную команду с каноническим `driver_id` в
качестве ключа, отправьте её повторно, затем отправьте битый JSON с тем же
ключом. Повтор считается как `duplicate`, а битый JSON можно увидеть в
[DLQ в Redpanda Console](docs/lab4/dlq-console.jpg).

```bash
rpk topic consume trip.events.v1 --num 1 --brokers "$BROKER_BROKERS"
rpk topic consume trip.commands.v1.dlq --num 1 --brokers "$BROKER_BROKERS"
rpk group describe trip-service --brokers "$BROKER_BROKERS"
```

Ключ `driver_id` направляет команды одного водителя в одну партицию. Там
обработка идёт по порядку, другие партиции из той же выборки обрабатываются
параллельно. `command_id` резервируется в `processed_commands` в одной транзакции
с созданием поездки и записью истории. Если транзакция уже прошла, повтор
завершается успешно. При ошибке транзакция вместе с резервированием откатывается.

```mermaid
flowchart TD
    A["Команда из Kafka"] --> B["Разобрать JSON и вызвать создание поездки"]
    B -->|Новая команда или повтор| C["Оффсет готов к коммиту"]
    B -->|Ошибка| D["Отправить исходную запись в DLQ"]
    D -->|Брокер подтвердил запись| C
    D -->|Брокер недоступен| E["Переподключиться с последнего коммита"]
    C --> F["Закоммитить обработанные оффсеты по партициям"]
    F -->|Ошибка коммита| E
```

При недоступности DLQ оффсет проблемного сообщения остаётся неподтверждённым,
чтобы запись можно было доставить после восстановления брокера. Сбой между
записью в DLQ и коммитом оффсета может продублировать запись в DLQ. При штатном
завершении сервис дожидается запросов HTTP и gRPC, завершает обработку текущих
команд с коммитом, затем закрывает клиентов и PostgreSQL.

Событие `trip.completed` публикуется после коммита завершения поездки. Если
процесс упадёт между коммитом и отправкой или брокер не примет событие, поездка
останется завершённой, а событие может потеряться. При ошибке отправки сервис
пишет `Error` и увеличивает `tripgo.events.published{result="error"}`. Клиенты
получают результат завершения из PostgreSQL.

## Метрики и тесты

| Метрика | Атрибуты |
|---|---|
| `rpc.server.duration`, `rpc.client.duration` | `rpc.method`, `rpc.grpc.status_code` |
| `messaging.publish.duration` | `messaging.destination.name` |
| `tripgo.events.published` | `event_type`, `result` со значениями `ok` и `error` |
| `tripgo.commands.consumed` | `result` со значениями `ok`, `duplicate` и `dlq` |
| `tripgo.consumer.lag` | Суммарный лаг группы по топику команд |

```bash
make generate          # нужен protoc, версии Go-плагинов зафиксированы в go.mod
make lint              # нужен golangci-lint v2.15.0
make test              # два прогона с -race, нужен C-компилятор
make test-integration  # PostgreSQL и брокер из .env
```

Интеграционный тест создаёт изолированную схему PostgreSQL, временные топики и
уникальную consumer-группу. Он отправляет битую запись, валидную команду и её
повтор в одну партицию, проверяет содержимое DLQ, поездку в БД, лаг и связность
W3C-контекста. Локальная настройка ЛР № 3 и материалы о пуле воркеров описаны
в [отчёте по ЛР № 3](docs/lab3/README.md).

Тесты gRPC-подписки проверяют несколько подписчиков, переполнение буфера при
заблокированной отправке, закрытие при завершении поездки, отмену клиентом и
остановку сервиса. `goleak` проверяет, что после этих сценариев не остаются горутины.

## Docker

`make docker-build` собирает образ `trip-service:lab4`. Сначала поднимите
окружение и примените миграции с хоста. На Linux с Docker Engine можно запустить
образ в сети хоста.

```bash
docker run --rm --network host --env-file .env.example --env-file .env trip-service:lab4
```

В Docker Desktop опубликуйте `8080` и `9091` из контейнера. Используйте
`host.docker.internal` для хостов в `DATABASE_URL`, `PUSH_GRPC_ADDR` и
`OTEL_EXPORTER_OTLP_ENDPOINT`. `BROKER_BROKERS` и адреса, которые Kafka
объявляет через advertised listeners, должны быть доступны из контейнера.
