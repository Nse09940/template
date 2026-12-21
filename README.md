# TripGo

TripGo создаёт и завершает поездки, записывает координаты водителя и
возвращает маршрут из PostgreSQL. В лабораторной № 4 поездками можно управлять
по HTTP и gRPC. Kafka принимает команды на создание поездки и публикует
события о её завершении. В ЛР № 5 исходящие вызовы получили ограниченные
повторы, а события завершения сохраняются в Transactional Outbox.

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
| `PUSH_REQUEST_TIMEOUT` | `1s` | Общий бюджет задачи отправки пуша, включая повторы |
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

## Устойчивость

Push Service и Kafka используют один механизм ретраев. Перед повтором номер
`n + 1` задержка равна `initial × multiplier^n` с верхней границей `max`.
Jitter случайно меняет задержку в пределах заданной доли с тем же потолком,
чтобы воркеры не повторяли запросы одновременно. Отмена контекста прерывает
ожидание. Один бюджет задачи ограничивает попытки и паузы, а меньший таймаут
оставляет время для повтора после зависшего вызова.

| Параметры | Значение по умолчанию | Назначение |
|---|---|---|
| `PUSH_REQUEST_TIMEOUT`, `PUSH_ATTEMPT_TIMEOUT` | `1s`, `300ms` | Бюджет задачи и таймаут одного gRPC-вызова |
| `BROKER_REQUEST_TIMEOUT`, `BROKER_ATTEMPT_TIMEOUT` | `2s`, `700ms` | Бюджет публикации и таймаут попытки |
| `PUSH_RETRY_MAX_ATTEMPTS`, `BROKER_RETRY_MAX_ATTEMPTS` | `3` | Лимит попыток с учётом первой |
| `{PUSH,BROKER}_BACKOFF_INITIAL`, `{PUSH,BROKER}_BACKOFF_MAX` | `100ms`, `2s` | Начальная задержка и потолок |
| `{PUSH,BROKER}_BACKOFF_MULTIPLIER`, `{PUSH,BROKER}_BACKOFF_JITTER` | `2.0`, `0.2` | Множитель роста и доля случайного разброса |
| `PUSH_RATE_LIMIT_RPS`, `PUSH_RATE_LIMIT_BURST` | `10`, `4` | Скорость пополнения и ёмкость корзины токенов |
| `PUSH_BREAKER_FAILURE_THRESHOLD`, `PUSH_BREAKER_OPEN_TIMEOUT`, `PUSH_BREAKER_SUCCESS_THRESHOLD` | `5`, `5s`, `2` | Порог ошибок, пауза до проб и порог успешных проб |

У Push Service повторяем `UNAVAILABLE`, `DEADLINE_EXCEEDED` и
`RESOURCE_EXHAUSTED`. Недействительный запрос завершает задачу сразу. Если при
`RESOURCE_EXHAUSTED` сервер передал `retry-after` в gRPC metadata, клиент использует
его задержку в пределах бюджета задачи. Поддерживаются оба формата HTTP-заголовка
`Retry-After`: секунды и дата. Kafka повторяет таймауты, временные сетевые ошибки
и ошибки брокера с признаком `Retriable`.

Все воркеры используют один token bucket. Каждый вызов, включая повтор, расходует
токен. При пустой корзине задача завершается сразу, чтобы очередь могла
обработать другие поездки. Если координата так и не пришла, сканер снова
поставит поездку в очередь на следующем тике. Решения видны в
`tripgo.ratelimit.decisions{result}`, повторы в `tripgo.retry.attempts`.

Circuit breaker общий для пула. В состоянии `closed` он считает временные
ошибки подряд. При пороге ошибок он переходит в `open`, и задачи завершаются
сразу. После паузы `half-open` пропускает ограниченное число проб. Для возврата
в `closed` требуется заданное число успешных проб. Временная ошибка пробы
снова открывает брейкер. Метрика `tripgo.circuitbreaker.transitions{state}`
показывает переходы.

## Transactional Outbox

Вариант A сохраняет `TripCompletedEvent` в `outbox_events` в той же транзакции,
что статус поездки и запись в истории. API отвечает после коммита PostgreSQL.
При падении Kafka завершённая поездка и её событие уже сохранены.

Воркер раз в `OUTBOX_POLL_INTERVAL` (по умолчанию `1s`) берёт до
`OUTBOX_BATCH_SIZE` событий (по умолчанию `10`). `FOR UPDATE SKIP LOCKED`
позволяет репликам разбирать разные строки. Для каждой поездки доступно только
самое раннее неопубликованное событие, даже если его повтор отложен.
Подтверждение Kafka записывает `published_at`. Ошибка увеличивает `attempts`,
сохраняет `last_error` и вычисляет `next_attempt_at` по тому же backoff. В
Kafka сохраняются ключ `trip_id`, исходный `event_id` и W3C TraceContext запроса.

Доставка работает по модели at-least-once. После сбоя между подтверждением
Kafka и коммитом PostgreSQL возможна повторная запись с тем же `event_id`.
При штатной остановке воркер завершает текущую пачку в пределах общего
таймаута, затем закрывается Kafka-клиент.

Чтобы проверить восстановление, остановите учебный брокер и завершите поездку.
API вернёт `200`, а событие будет видно в таблице с пустым `published_at`.
После запуска брокера у той же записи появится время публикации, а событие
можно прочитать из `trip.events.v1`.

```sql
SELECT id, aggregate_id, attempts, last_error, next_attempt_at, published_at
FROM outbox_events ORDER BY created_at DESC LIMIT 10;
```

## Проверка сбоев

Для проверки Push Service подставьте `PUSH_ADMIN_URL` из `.env` учебного
окружения. Сравните метрики на той же нагрузке до и после изменений.

```bash
curl -fsS -X POST "$PUSH_ADMIN_URL/admin/behaviour" \
  -H 'content-type: application/json' -d '{"fail_rate":0.5,"latency_ms":2000}'
# Соберите метрики. Для отдельной проверки открытия брейкера используйте fail_rate=1.
curl -fsS -X POST "$PUSH_ADMIN_URL/admin/behaviour" \
  -H 'content-type: application/json' -d '{"fail_rate":0,"latency_ms":0}'
```

Локальный прогон с учебной заглушкой использовал 16 активных поездок,
4 воркера, опрос каждые 250 мс и порог устаревания координаты 1 с. Оба
замера длились 15 с при `fail_rate=0.5` и `latency_ms=2000`. Таблица сравнивает
базу `1f35684` и реализацию ЛР № 5.

| Показатель | До | После |
|---|---:|---:|
| Завершённые gRPC-вызовы Push Service | 52 | 12 |
| Средняя длительность задачи воркера | 1000,45 мс | 4,78 мс |
| Задачи в очереди на момент замера | 12 | 0 |
| Занятые воркеры на момент замера | 4 | 0 |

При задержке 2 с вызовы превышали бюджет в обоих прогонах. В реализации ЛР № 5
брейкер трижды открылся, и воркеры быстро освобождались при отказе. В отдельном
прогоне со 100% ошибок запросы прекратились в состоянии `open`. После сброса
параметров пробные вызовы прошли и брейкер вернулся в `closed`.

На двух экземплярах TripGo при остановленной Redpanda запрос завершения вернул
`200`, а outbox сохранил ошибку и запланировал повтор. После запуска брокера у
записи появился `published_at`, и в топике подтвердилось одно событие с её
`event_id` и исходным trace ID.

## Метрики и тесты

| Метрика | Атрибуты |
|---|---|
| `rpc.server.duration`, `rpc.client.duration` | `rpc.method`, `rpc.grpc.status_code` |
| `messaging.publish.duration` | `messaging.destination.name` |
| `tripgo.events.published` | `event_type`, `result` со значениями `ok` и `error` |
| `tripgo.commands.consumed` | `result` со значениями `ok`, `duplicate` и `dlq` |
| `tripgo.consumer.lag` | Суммарный лаг группы по топику команд |
| `tripgo.outbox.pending` | Количество неопубликованных событий |
| `tripgo.outbox.published` | `result` со значениями `ok` и `error` |
| `tripgo.outbox.age` | Возраст самого старого ожидающего события в секундах |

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

`make docker-build` собирает образ `trip-service:lab5`. Сначала поднимите
окружение и примените миграции с хоста. На Linux с Docker Engine можно запустить
образ в сети хоста.

```bash
docker run --rm --network host --env-file .env.example --env-file .env trip-service:lab5
```

В Docker Desktop опубликуйте `8080` и `9091` из контейнера. Используйте
`host.docker.internal` для хостов в `DATABASE_URL`, `PUSH_GRPC_ADDR` и
`OTEL_EXPORTER_OTLP_ENDPOINT`. `BROKER_BROKERS` и адреса, которые Kafka
объявляет через advertised listeners, должны быть доступны из контейнера.
