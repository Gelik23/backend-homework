# API модерации объявлений

Итоговый проект: [Gelik23/backend-homework](https://github.com/Gelik23/backend-homework).

## Запуск итогового сервиса

Нужны Python 3.12, Docker с Compose и свободные порты 5435, 6379,
9092, 8080, 8000–8002, 9090 и 3000. Все команды выполняются из
`moderation-api`. Подготовьте окружение и данные один раз:

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip install --no-deps -r requirements-pgmigrate.txt
docker compose up -d --wait
sh docker/redpanda/create_topics.sh
pgmigrate -d db -t latest migrate
python -m scripts.seed
```

В трёх отдельных терминалах откройте `moderation-api`, активируйте
`source .venv/bin/activate` и запустите по одному процессу:

```sh
fastapi dev --host 0.0.0.0
```

```sh
python -m jobs.outbox_relay
```

```sh
python -m jobs.moderation_worker
```

`GET /health/ready` на <http://127.0.0.1:8000/health/ready> проверяет
PostgreSQL и Redis. Документация API: <http://127.0.0.1:8000/docs>;
Redpanda Console: <http://localhost:8080>; Prometheus:
<http://localhost:9090>; Grafana: <http://localhost:3000>.

По расписанию монитор запускается каждые пять минут, чистка outbox — ежедневно в 03:00.
Для ручного запуска используйте `python -m jobs.moderation_monitor` и
`python -m jobs.outbox_cleanup`. Для cron скопируйте строки из
`jobs/crontab.example` в `crontab -e`, заменив `PROJECT_DIR` на абсолютный
путь к вашей папке `moderation-api`. Его можно получить командой `pwd`.

Тесты разделены по зависимостям:

```sh
pytest -m "not integration"
pytest -m integration
```

Изоляция unit-тестов проверена с заведомо недоступными адресами PostgreSQL,
Redis и Kafka: `81 passed, 72 deselected`. С работающими зависимостями
интеграционные тесты дали `72 passed, 81 deselected`. Им нужны запущенные
PostgreSQL и Redis. Нагрузочный сценарий запускается командой
`docker compose run --rm k6 run -e RATE=100 -e DURATION=20s /scripts/k6.js`;
подробные результаты и настройки приведены в разделе «Нагрузочное тестирование».

## Структура сервиса

`routers/` принимает HTTP-запросы и формирует ответы. `service.py` выполняет
модерацию и управляет кэшированием синхронного предсказания. `repository.py`
работает с PostgreSQL и кэшем сохранённых задач. Подключения к внешним
сервисам создаются отдельно: PostgreSQL — в `database.py`, Redis — в
`cache_storage.py`, Kafka — в `clients/kafka.py`; их параметры читаются из
`settings.py`. Relay, воркер, монитор и чистка outbox находятся в `jobs/` и
запускаются независимо от API.

## Сценарий для скринкаста

[Готовый скринкаст (1 мин 27 с)](https://disk.yandex.ru/i/mBvRRYIwCs8M0w)
показывает API, сообщение в Redpanda, результат воркера, кэш Redis,
Prometheus и Grafana.

После подготовки окружения из раздела «Запуск итогового сервиса» запустите
API и воркер с короткой задержкой модели, чтобы уложить демонстрацию в
1–2 минуты: `MODEL_DELAY_MIN_S=0.1 MODEL_DELAY_MAX_S=0.3 fastapi dev --host 0.0.0.0`
и `MODEL_DELAY_MIN_S=0.1 MODEL_DELAY_MAX_S=0.3 python -m jobs.moderation_worker`.
Relay запускается обычной командой из инструкции выше.

```sh
ITEM_ID=$(python -c 'import json; print(json.load(open("load/item_ids.json"))[0])')
CACHE_ITEM_ID=$(python -c 'import json; print(json.load(open("load/item_ids.json"))[1])')
TRACE_ID=demo-$(date +%s)
curl -i -X POST http://localhost:8000/async_predict \
  -H 'Content-Type: application/json' -H "X-Request-ID: $TRACE_ID" \
  -d "{\"item_id\":$ITEM_ID}"
```

1. В ответе команды выше покажите HTTP 202, `task_id` и заголовок
   `X-Request-ID`. Сохраните `task_id` для следующего шага.
2. В Redpanda Console (<http://localhost:8080>) покажите сообщение в
   `moderation.requests` и группу `moderation-worker`. Повторяйте
   `curl http://localhost:8000/moderation_result/<task_id>`, пока статус не
   станет `completed`.
3. Найдите один `trace_id` в `logs/api.jsonl`, `logs/relay.jsonl` и
   `logs/worker.jsonl` через `rg "$TRACE_ID" logs/{api,relay,worker}.jsonl`.
4. Для кэша сбросьте один тестовый ключ командой
   `docker compose exec -T redis redis-cli DEL "moderation:prediction:$CACHE_ITEM_ID"`.
   Дважды вызовите
   `curl -X POST "http://localhost:8000/simple_predict?item_id=$CACHE_ITEM_ID"`,
   затем покажите
   `cache_requests_total` на <http://localhost:8000/metrics>. Первый вызов
   увеличивает `miss`, второй — `hit`.
5. Откройте <http://localhost:9090/targets> и дашборд
   <http://localhost:3000/d/moderation/moderation-service>.

Сквозная проверка после разделения клиентов: задача `955` для объявления `712`
перешла в `completed`; outbox отмечен опубликованным, в `processed_events`
одна запись, результат найден в Redis. Логи API, relay и воркера содержат
`trace_id=final-check-ed60e61323ad`. Проверка кэша на объявлении `713`
дала 231,1 мс при промахе и 4,2 мс при попадании; счётчики `miss` и `hit`
увеличились по одному разу.

## Шаг 1. HTTP API и базовая архитектура

`POST /predict` принимает JSON со всеми семью полями.

```sh
curl -X POST http://127.0.0.1:8000/predict \
  -H 'Content-Type: application/json' \
  -d '{
    "seller_id": 12,
    "is_verified_seller": false,
    "item_id": 42,
    "name": "Настольная лампа",
    "description": "Лампа в хорошем состоянии",
    "category": 3,
    "images_qty": 0
  }'
```

Сервис вернет HTTP `200` и JSON-значение `true`. Оно означает, что найдено нарушение. У подтвержденного продавца результат всегда `false`. Для неподтвержденного продавца результат `false`, если есть хотя бы одно изображение.

- Сервис возвращает `400`, если в JSON есть синтаксическая ошибка, тело запроса отсутствует или данные не соответствуют схеме. Например, пропущено обязательное поле, указан неверный тип или количество изображений отрицательное. Детали находятся в поле `detail`.
- Сервис возвращает `500`, если при проверке произошла внутренняя ошибка. Ответ содержит `{"detail": "Internal server error"}`.

В `main.py` собирается приложение. Обработчик в `routers/predict.py` принимает запрос и формирует HTTP-ответ. Репозиторий в `repository.py` возвращает минимум фотографий для продавца. Сервис в `service.py` сравнивает количество фотографий с этим минимумом.

### Тесты базового API

```sh
python -m pytest -q
```

Также можно запускать тесты напрямую.

```sh
pytest -q
```


## Шаг 2. PostgreSQL и предсказание по идентификатору

Все команды выполняются из `moderation-api`, Python 3.12. При переносе проекта
создай `.venv` заново командами выше. Docker Desktop должен быть запущен.

```sh
docker compose up
```

Оставь эту команду работающей. В другом терминале из той же папки:

```sh
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip install --no-deps -r requirements-pgmigrate.txt
pgmigrate -d db -t latest migrate
fastapi dev
```

`requirements-pgmigrate.txt` устанавливается с `--no-deps`: мигратор требует
пакет `psycopg2`, а курс использует его готовую бинарную сборку
`psycopg2-binary`. Остальные зависимости мигратора (`sqlparse`, `PyYAML`)
указаны в основном `requirements.txt`. Это исключает сборку драйвера и
установку системных заголовков PostgreSQL.

Конфигурация миграций — `db/migrations.yml`. PostgreSQL 16 доступен на
`localhost:5435`, база `hw`, пользователь и пароль `postgres`.
Повторная команда миграции не применяет уже выполненные миграции.
Данные хранятся в томе `pg_data`; `docker compose down` сохраняет том.

### Схема и репозитории

`users`: `id`, `first_name`, `last_name`, `is_verified`, `violations_qty`.
`advertisements`: `id`, `seller_id`, `name`, `description`, `category`, `images_qty`.
Связь один ко многим: `advertisements.seller_id` ссылается на `users.id`.
Все поля обязательны; количества неотрицательны. ID генерируются через `SERIAL`.
Категория хранится как целое число: перечня категорий в задании нет.

`UserRepository.create` и `AdvertisementRepository.create` создают записи и
возвращают ID. `AdvertisementRepository.get_for_prediction` получает все семь
полей прежней схемы одним SQL-запросом с `JOIN users`. SQL использует плейсхолдеры.
`SimplePredictionService` проверяет наличие объявления и вызывает прежний
`ModerationService`. `violations_qty` хранится, но не меняет правило модерации.
`/simple_predict` читает объявление через пул и освобождает соединение до
вызова модели. Перед записью промаха в Redis он повторно проверяет, что
объявление открыто: это исключает устаревшую запись после `/close`.

### Запрос по `item_id`

Допущение: используем POST, как у `/predict`, и query-параметр, как в сигнатуре
`simple_predict(item_id: int)` из задания. Тело JSON для этой ручки не требуется.

```sh
curl -X POST 'http://127.0.0.1:8000/simple_predict?item_id=42'
```

- `200` и JSON `true` либо `false` — тот же формат и правило, что у `/predict`.
- `400` — обязательный `item_id` отсутствует, не является целым или выходит за
  диапазон `1..2147483647` (положительный ID, помещающийся в PostgreSQL INTEGER).
- `404` и `{"detail": "Advertisement not found"}` — объявления нет в БД.
- `500` и `{"detail": "Internal server error"}` — внутренняя ошибка предсказания.
- `503` — модель превысила таймаут или PostgreSQL недоступна.

Пример данных для ручной проверки (через psql внутри контейнера):

```sh
docker compose exec postgres psql -U postgres -d hw
```

```sql
INSERT INTO users (first_name, last_name, is_verified, violations_qty)
VALUES ('Анна', 'Иванова', false, 0) RETURNING id;
-- Подставь полученный ID вместо 1.
INSERT INTO advertisements (seller_id, name, description, category, images_qty)
VALUES (1, 'Лампа', 'Рабочая лампа', 3, 0) RETURNING id;
```

Для curl используй ID из второго INSERT.

### Проверки PostgreSQL и API

После запуска PostgreSQL и миграций:

```sh
pytest
python -m pytest
```

Старые тесты `/predict` сохранены. Новые тесты проверяют оба результата и
совпадение с `/predict`, входные значения и границы, отсутствие записи,
ошибки сервиса и запроса к БД, создание пользователей и объявлений,
внешний ключ и неотрицательные количества. Данные создаются фикстурами в
транзакции, которая откатывается после каждого теста. Таблицы не очищаются,
существующие данные сохраняются; последовательности ID могут увеличиваться.
Тесты используют настоящую PostgreSQL и не пропускаются при ее недоступности.

## Шаг 3. Фоновая модерация через Kafka

Все команды ниже выполняются из папки `moderation-api`. Нужны Python 3.12,
Docker с Compose и свободные порты 5435, 9092, 8080.

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip install --no-deps -r requirements-pgmigrate.txt
docker compose up -d --wait
sh docker/redpanda/create_topics.sh
pgmigrate -d db -t latest migrate
```

В четырёх отдельных терминалах из этой папки с активированным `.venv`:

```sh
fastapi dev
python -m jobs.outbox_relay
python -m jobs.moderation_worker
python -m jobs.moderation_monitor
```

Последняя команда запускается один раз. Для запуска каждые пять минут есть
`jobs/crontab.example`; путь к своей копии проекта укажите в `PROJECT_DIR`.
Redpanda Console открывается по адресу <http://localhost:8080>.
При запуске вне хоста можно задать `POSTGRES_HOST`, `POSTGRES_PORT`,
`POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD` и
`KAFKA_BOOTSTRAP_SERVERS`.

`POST /async_predict` принимает тело `{"item_id": 42}` и возвращает HTTP 202
с `{"task_id": 1, "status": "pending"}`. Если объявления нет, ответ 404;
неверный `item_id` даёт 400. В одной транзакции создаются задача и outbox
событие. `GET /moderation_result/1` возвращает `task_id`, `status`,
`is_violation` и `error_message`; неизвестный ID даёт 404. Таблица задач
сохраняет `item_id` без внешнего ключа: если объявление удалено после постановки
задачи, воркер сможет сохранить её статус `failed`.

Relay берёт неопубликованные события через `FOR UPDATE SKIP LOCKED` и помечает
их только после подтверждения Kafka. Воркер подтверждает offset после
транзакционной записи результата либо после отправки в DLQ и записи ошибки.
Повторные события пропускаются по `processed_events`. Параметры подключения
по умолчанию: PostgreSQL `localhost:5435`, Kafka `localhost:9092`.
Воркер повторяет только временные сбои PostgreSQL, таймаут модели и
`ModelError` с exponential backoff и jitter. Ошибки формата сообщения,
отсутствующее объявление и неожиданные ошибки модели сразу отправляются
в DLQ; задача с известным `task_id` переводится в `failed`.

`/predict` и `/simple_predict` пишут аудит через FastAPI `BackgroundTasks` в
`logs/predictions.jsonl`. Если сервис перезапустится сразу после ответа,
аудит-запись может потеряться: задача живёт только в памяти процесса. Поэтому
модерацию запускаем через транзакционный outbox и отдельный воркер.

Монитор пишет JSON-метрики в `logs/moderation_monitor.log`; одновременные
запуски защищены `flock`. Если БД недоступна, записывается строка с `ok=false`
и причиной ошибки. Тесты `tests/test_moderation_monitor.py` проверяют запись
метрик, сбой БД и немедленный выход при занятом замке. Логи не включаются
в Git.

Проверка после запуска контейнеров и миграций:

```sh
python -m pytest -q
```

Тесты Kafka не требуют: producer заменяется моками. Для интеграционных
проверок API, relay и воркера нужна PostgreSQL.

### Очистка outbox и масштабирование воркеров

`python -m jobs.outbox_cleanup` удаляет опубликованные строки `outbox` старше
суток и строки `processed_events` старше семи дней. Скрипт берёт
`pg_try_advisory_lock` на время обеих операций; если другой экземпляр уже
работает, новый завершается сразу. В `jobs/crontab.example` добавлен запуск
чистки каждый день в 03:00.

Воспроизводимая проверка конкурентной блокировки (из папки `moderation-api`):
первый сеанс имитирует уже работающую копию скрипта. Оставьте в нём открытым
PostgreSQL и удерживайте тот же advisory lock, который берёт скрипт:

```sh
docker compose exec postgres psql -U postgres -d hw
```

```sql
SELECT pg_try_advisory_lock(5570746319913697614); -- true
```

Пока сеанс открыт, во втором терминале запустите:

```sh
python -m jobs.outbox_cleanup
```

Скрипт сразу завершится с сообщением `Outbox cleanup is already running` и
ничего не удалит. После проверки снимите замок в первом терминале командой
`SELECT pg_advisory_unlock(5570746319913697614);`. Автоматический тест
запускает две копии `cleanup` на разных соединениях одновременно: первая
удерживает lock, вторая немедленно выходит без удаления строк. Запуск:
`pytest -q tests/test_outbox_cleanup.py::test_cleanup_exits_immediately_if_another_copy_holds_lock`.

Воркер обрабатывает `SIGTERM` и `SIGINT`: после сигнала он заканчивает текущее
сообщение, подтверждает offset, закрывает Kafka consumer и producer и выходит
с кодом 0. В ожидании новых сообщений выход занимает до одной секунды.

Для проверки масштабирования запустите в трёх терминалах одну команду:

```sh
python -m jobs.moderation_worker
```

Все три процесса входят в группу `moderation-worker`. На снимке Redpanda
Console → Consumer Groups видно состояние `Stable`: партиции 0, 1 и 2 топика
`moderation.requests` назначены трём разным участникам группы, по одной
каждому. Идентификаторы участников меняются при каждом запуске.

![Три воркера и распределение партиций в Redpanda Console](docs/consumer-group-three-workers.jpg)

Порядок обработки сообщений одного объявления сохраняется в пределах Kafka:
ключом служит строковый `item_id`, поэтому сообщения попадают в одну партицию,
а в группе её читает только один воркер, последовательно и с ручным
подтверждением offset. После перебалансировки возможна повторная доставка;
`processed_events` защищает от повторного предсказания. Если несколько relay
одновременно публикуют задачи одного объявления, порядок их создания в БД
не обязательно совпадёт с порядком публикации в Kafka.

## Шаг 4. Redis и закрытие объявлений

Из папки `moderation-api` поднимите PostgreSQL, Redpanda и Redis и примените
миграцию `V003`. После установки зависимостей сервис, relay и воркер запускаются
теми же командами, что в разделе «Фоновая модерация через Kafka».

```sh
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip install --no-deps -r requirements-pgmigrate.txt
docker compose up -d --wait
sh docker/redpanda/create_topics.sh
pgmigrate -d db -t latest migrate
fastapi dev
```

В другом терминале запустите `python -m jobs.outbox_relay`, в третьем —
`python -m jobs.moderation_worker`. Адрес Redis по умолчанию
`redis://localhost:6379/0`; его можно изменить переменной `REDIS_URL`.

`GET /moderation_result/{task_id}` сначала читает Redis. При промахе репозиторий
запрашивает PostgreSQL и сохраняет ответ в Redis. Статус `pending` хранится
5 секунд, потому что скоро изменится; `completed` и `failed` — 1 час. Воркер
удаляет ключ после записи результата, а `/close` удаляет ключи задач объявления
при закрытии. TTL служит запасной защитой от устаревшей записи после сбоя.

`POST /close?item_id=42` отмечает объявление закрытым и удаляет все его
результаты модерации. Повторное закрытие существующего объявления допустимо.
После закрытия `/simple_predict` и `/async_predict` возвращают 404 для этого
`item_id`, а запросы удалённых результатов тоже возвращают 404.
Оценка объявления в `/predict`, `/simple_predict` и воркере имитирует работу
модели асинхронной случайной задержкой от 0,1 до 6 секунд.

Тесты с PostgreSQL или Redis отмечены `integration`. Запуск по группам:

```sh
pytest -m integration
pytest -m "not integration"
```

## Шаг 5. Наблюдаемость и устойчивость

Все команды выполняются из `moderation-api` в отдельных терминалах. Python
3.12 и Docker Desktop должны быть запущены. После установки зависимостей:

```sh
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip install --no-deps -r requirements-pgmigrate.txt
docker compose up -d --wait
sh docker/redpanda/create_topics.sh
pgmigrate -d db -t latest migrate
python -m scripts.seed
```

Запуск по одному процессу на терминал:

```sh
MODEL_DELAY_MIN_S=0.05 MODEL_DELAY_MAX_S=0.3 fastapi dev --host 0.0.0.0
```

```sh
python -m jobs.outbox_relay
```

```sh
python -m jobs.moderation_worker
```

```sh
docker compose run --rm k6 run -e RATE=100 -e DURATION=20s /scripts/k6.js
```

Prometheus: <http://localhost:9090>, Grafana: <http://localhost:3000>.
Datasource и дашборд `Moderation Service` загружаются автоматически из
`observability/grafana/provisioning`; вручную их создавать не нужно. Три
Prometheus job (`api`, `worker`, `relay`) опрашивают процессы каждые 5 секунд.
Метрики Prometheus сохраняются в Docker-томе 31 день, чтобы покрыть
30-дневное окно SLO.
Метрики доступны на `:8000/metrics`, `:8001/metrics`, `:8002/metrics`.
`GET /health/live` не проверяет зависимости; `GET /health/ready` проверяет
PostgreSQL и Redis. Health и `/metrics` не входят в RED-метрики.

Настройки модели: `MODEL_DELAY_MIN_S=0.1`, `MODEL_DELAY_MAX_S=6`,
`MODEL_FAILURE_RATE=0`, `MODEL_TIMEOUT_S=3`. Границы задержки и нулевая
доля ошибок сохраняют базовое поведение модели. Таймаут ограничивает ожидание
результата. При таймауте синхронные ручки отвечают `503` с предложением использовать
`/async_predict`; воркер считает таймаут временной ошибкой и повторяет задачу.
`PREDICTION_CACHE_TTL_S=300` управляет временем жизни кэша
`/simple_predict`, в секундах. Сохранённые результаты асинхронных задач имеют
прежние TTL 5 секунд для `pending` и час для конечных статусов. Redis клиент
переиспользуется между запросами, а время подключения и чтения ограничено
150 мс.

### Зависимости и пул соединений

`/simple_predict` читает объявление через пул, возвращает соединение и затем
вызывает модель. При промахе кэша он ещё раз кратко берёт соединение:
блокирует строку объявления до записи в Redis, чтобы одновременный `/close`
не оставил устаревший результат. Воркер также читает данные и сохраняет
результат в двух коротких обращениях к пулу. При 1000 RPS и
среднем ожидании модели 175 мс удержание соединения во время вычисления
потребовало бы около 175 одновременных соединений по закону Литтла, хотя
размер пула API — 10. Ожидание свободного соединения ограничено 200 мс,
после чего клиент получает `503`.

Проверка деградации Redis на работающем сервисе:

```sh
docker compose stop redis
curl -X POST 'http://localhost:8000/simple_predict?item_id=ID_ИЗ_SEED'
curl http://localhost:8000/health/ready
docker compose start redis
```

В живой проверке `/simple_predict` продолжил отвечать `200`, readiness
вернул `200` и `"status":"degraded"`; после запуска Redis readiness снова
вернул `"status":"ok"` без перезапуска API. При недоступной PostgreSQL
readiness отвечает `503`, а liveness остаётся `200`. Это также проверено
остановкой контейнера PostgreSQL: запрос к не закэшированному объявлению
вернул `503` за 5 мс; после `docker compose start postgres` readiness и
предсказание снова отвечали `200`.

### Нагрузочное тестирование

`python -m scripts.seed` создаёт 1000 объявлений и сохраняет их ID в
`load/item_ids.json` (локальный файл не входит в Git). k6 использует открытую
модель `constant-arrival-rate`, поэтому `RATE` задаёт предложенную частоту,
а фактический RPS может быть ниже при перегрузке. Для сравнения холодного
и тёплого кэша использовали:

```sh
python -m scripts.clear_seed_cache
docker compose run --rm k6 run -e RATE=10 -e DURATION=20s /scripts/k6.js
python -m scripts.clear_seed_cache
python -m scripts.warm
docker compose run --rm k6 run -e RATE=10 -e DURATION=20s /scripts/k6.js
```

`clear_seed_cache` удаляет ровно ключи тестовых объявлений: для данного
сценария кэш становится пустым, а другие ключи Redis сохраняются. На
выделенном пустом стенде тот же холодный старт можно получить через
`FLUSHALL`. Порог доступности k6 считает ответы `5xx` и запросы без
HTTP-ответа; клиентские `4xx` не расходуют бюджет доступности из `SLO.md`.
Во всех измерениях модель работала с задержкой 0,05–0,3 с,
`MODEL_FAILURE_RATE=0`; API запущен одним процессом на `0.0.0.0:8000`
командой `uvicorn main:app --host 0.0.0.0 --no-access-log` с указанными выше
переменными окружения, чтобы запись access log не влияла на нагрузочные замеры;
запуски k6 длились 20 секунд. Значения p50/p95/p99 и фактического RPS взяты
из k6, доля попаданий — из `cache_requests_total` на дашборде
(попадания / (попадания + промахи)).

| Кэш | RATE | Факт. RPS | p50, мс | p95, мс | p99, мс | Ошибки | Hit ratio |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Холодный | 10 | 9,9 | 167,1 | 298,5 | 308,9 | 0% | 12,5% |
| Тёплый | 10 | 10,0 | 6,5 | 7,7 | 8,5 | 0% | 100% |
| Тёплый | 100 | 100,0 | 3,5 | 4,9 | 5,9 | 0% | 100% |
| Тёплый | 1000 | 1000,0 | 0,9 | 1,3 | 3,0 | 0% | 100% |
| Тёплый | 1500 | 1499,9 | 1,3 | 6,5 | 21,2 | 0% | 100% |
| Тёплый | 2000 | 1081,9 | 768,3 | 844,3 | 858,6 | 0% | —* |

\* На прогоне `RATE=2000` часть обращений к Redis завершилась ошибкой:
API переходил на PostgreSQL. Поэтому для него нельзя считать устойчивую
долю попаданий по успешным операциям кэша. k6 не смог запустить 17 794
запланированные итерации из-за предела 800 VU; p95 превысил SLO 500 мс.
Предел этой конфигурации лежит между 1500 и 2000 предложенными RPS.
Нагрузка исчерпывает возможности обработки API и Redis на этом компьютере;
высокая конкуренция и лимит VU самого генератора также влияют на результат.
Это измерение одной машины, а не универсальная пропускная способность сервиса.

Все строки повторно измерены после исправления конкурентного `/close`,
команды прогрева кэша и режима `--no-access-log`. В холодном прогоне было
25 попаданий и 175 промахов; `scripts.warm` затем прогрел все 1000 ключей.

Скриншоты ниже сделаны во время отдельного 30-секундного повторного прогона
`RATE=2000`: фактическая скорость составила 919 RPS, p95 — 1,15 с,
ошибок не было. Цель по задержке снова нарушена, при этом CPU API достигал
примерно 1,1 ядра, а пул PostgreSQL оставался свободным.

![Дашборд Grafana во время прогона RATE=2000](docs/dashboard-heavy.png)

![CPU API и свободный пул PostgreSQL при тяжёлой нагрузке](docs/dashboard-saturation.png)

### SLO и алерт

Два SLO, PromQL и бюджеты ошибок приведены в [`SLO.md`](SLO.md). Алерт
`SimplePredictErrorBudgetBurn` требует превышения 14,4-кратного burn rate
одновременно в окнах 1 час и 5 минут. Для проверки с инъекцией отказов
запустите API с `MODEL_FAILURE_RATE=0.2` и
`PREDICTION_CACHE_TTL_S=1` (односекундный TTL не скрывает отказы модели),
очистите только тестовые ключи и запустите нагрузку:

```sh
MODEL_DELAY_MIN_S=0.05 MODEL_DELAY_MAX_S=0.3 MODEL_FAILURE_RATE=0.2 PREDICTION_CACHE_TTL_S=1 fastapi dev --host 0.0.0.0
python -m scripts.clear_seed_cache
docker compose run --rm k6 run -e RATE=20 -e DURATION=2m /scripts/k6.js
```

На чистой временной базе Prometheus алерт перешёл в `firing`: k6 получил
478 ошибок из 2400 запросов (19,9%). Снимок
страницы <http://localhost:9090/alerts>:

![Алерт SimplePredictErrorBudgetBurn в состоянии firing](docs/alert-firing.png)

Проверки: `pytest -m integration`, `pytest -m "not integration"` и
`docker compose config -q`.

### Ограничение модели под нагрузкой

Для синхронных `/predict` и `/simple_predict` число одновременных вызовов
модели ограничено `asyncio.Semaphore`. Настройки: `MODEL_MAX_CONCURRENCY=32`
и `MODEL_QUEUE_TIMEOUT_S=0.05` по умолчанию. Если слот за это время не
освободился, ручка отвечает `503` с `Retry-After: 1`; бесконечной очереди
нет. `/simple_predict` резервирует слот до чтения из PostgreSQL, чтобы
отклонённые запросы не занимали пул БД. Кэшированный ответ возвращается до
резервирования слота. Асинхронный воркер этим лимитом не ограничен.
`model_in_flight` показывает текущие вызовы модели в API,
`model_rejected_total` считает отказы по лимиту. `MODEL_MAX_CONCURRENCY=0`
отключает ограничение для сравнительного прогона.

Сравнение выполнено на одной машине и одной ручке `/predict`, без кэша:
предложенная нагрузка 2000 запросов/с в течение 20 секунд, что выше
достигнутого для `/simple_predict` уровня 1500 запросов/с. В обоих случаях
`MODEL_DELAY_MIN_S=0.05`, `MODEL_DELAY_MAX_S=0.3`,
`MODEL_QUEUE_TIMEOUT_S=0.02`, один процесс API. Менялся только
`MODEL_MAX_CONCURRENCY`. В одном терминале запустить API с лимитом `0`,
в другом — тест, затем перезапустить API с лимитом `32` и повторить тест:

```sh
MODEL_DELAY_MIN_S=0.05 MODEL_DELAY_MAX_S=0.3 MODEL_MAX_CONCURRENCY=0 MODEL_QUEUE_TIMEOUT_S=0.02 uvicorn main:app --host 0.0.0.0 --no-access-log
python -m scripts.run_bulkhead_load unbounded --rate 2000 --duration 20s
MODEL_DELAY_MIN_S=0.05 MODEL_DELAY_MAX_S=0.3 MODEL_MAX_CONCURRENCY=32 MODEL_QUEUE_TIMEOUT_S=0.02 uvicorn main:app --host 0.0.0.0 --no-access-log
python -m scripts.run_bulkhead_load bounded --rate 2000 --duration 20s
```

Команды запуска API выполняются **по очереди**; `run_bulkhead_load.py`
запускается в отдельном терминале. Скрипт сохраняет сводку k6 в
`load/results/` и сразу после нагрузки посылает серии из 10 параллельных
запросов. Время восстановления — до первой серии, где все 10 ответов имеют
статус `200` и задержку менее 500 мс. `gracefulStop=0s` обрывает ещё
выполняющиеся итерации k6, чтобы замер начинался сразу после 20 секунд.

| Лимит модели | Факт. RPS | p99 успешных, мс | Ошибки HTTP | Восстановление, с |
| --- | ---: | ---: | ---: | ---: |
| Выключен (`0`) | 943,2 | 4113,3 | 24,56% | 1,69 |
| 32 вызова | 1929,2 | 685,2 | 92,80% | 0,27 |

Без ограничения k6 достиг лимита 800 виртуальных пользователей и пропустил
20 325 запланированных итераций. С ограничением 32 939 запросов получили
быстрый отказ по `model_rejected_total`, а
`db_pool_acquire_timeouts_total` остался равен нулю. Большая доля ошибок
при лимите ожидаема: лишние запросы получают `503` и могут повторить попытку
по `Retry-After`. У успешно принятых запросов p99 заметно ниже; после снятия
нагрузки сервис быстрее возвращается к ответам менее 500 мс.

### Сквозной `trace_id`

Middleware принимает `X-Request-ID` или создаёт UUID и возвращает его в
ответе. Значение хранится в `contextvars`, записывается в столбец
`outbox.trace_id` (миграция `V004__outbox_trace_id.sql`), передаётся relay в
Kafka-заголовке `trace_id` и подхватывается воркером. Приложение пишет JSON
логи в `logs/api.jsonl`, `logs/relay.jsonl`, `logs/worker.jsonl`; каждая
строка содержит `trace_id`. Метрики используют только прежние лейблы без
`trace_id`.

Проверка на запущенных API, relay и worker с существующим объявлением
`item_id=712` (на новой базе возьмите ID из `load/item_ids.json`):

```sh
curl -i -X POST http://localhost:8000/async_predict \
  -H 'Content-Type: application/json' \
  -H 'X-Request-ID: hw6-bonus-trace-20261218-a1' \
  -d '{"item_id":712}'
rg 'hw6-bonus-trace-20261218-a1' logs/{api,relay,worker}.jsonl
```

Выполненный запрос вернул `202`, заголовок
`X-Request-ID: hw6-bonus-trace-20261218-a1` и
`{"task_id":764,"status":"pending"}`. Строки из логов этого запроса:

```json
{"time":"2026-12-18T09:11:27.908376+00:00","level":"INFO","logger":"routers.async_predict","message":"moderation_task_created","trace_id":"hw6-bonus-trace-20261218-a1","task_id":764,"item_id":712}
{"time":"2026-12-18T09:11:28.005655+00:00","level":"INFO","logger":"__main__","message":"outbox_event_published","trace_id":"hw6-bonus-trace-20261218-a1","event_id":"736b2145-0b6c-4b05-94c4-3f2298f9e8b1","topic":"moderation.requests"}
{"time":"2026-12-18T09:11:28.622357+00:00","level":"INFO","logger":"__main__","message":"moderation_event_completed","trace_id":"hw6-bonus-trace-20261218-a1","event_id":"736b2145-0b6c-4b05-94c4-3f2298f9e8b1","task_id":764}
```

## Шаг 6. Тестирование всего сервиса

`pytest -q` запускает полный набор: 153 теста. Для отдельных запусков
используйте `pytest -m "not integration"` (81 unit-тест) и
`pytest -m integration` (72 теста с PostgreSQL и Redis). Unit-тесты проходят
с недоступными адресами PostgreSQL, Redis и Kafka; Kafka producer и consumer
в тестах заменены моками. Интеграционные фикстуры откатывают тестовые
транзакции, поэтому повторный запуск проходит без конфликтов данных.

Тесты проверяют HTTP API и ошибки, репозитории и кэш, фоновые процессы,
повторные попытки и DLQ, таймауты, метрики, `trace_id` и конкурентные
сценарии закрытия объявления и чистки outbox.
