# API модерации объявлений

## Запуск

Выполни команды из папки `moderation-api`. Проект проверен на Python 3.12.

```sh
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip install --no-deps -r requirements-pgmigrate.txt
fastapi dev
```

Интерактивная документация открывается по адресу <http://127.0.0.1:8000/docs>.

## Запрос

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

## Тесты

```sh
python -m pytest -q
```

Также можно запускать тесты напрямую.

```sh
pytest -q
```


## ДЗ 3: PostgreSQL и предсказание по идентификатору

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
`ModerationService`. `violations_qty` хранится, но не меняет правило из ДЗ 1.
Соединение `asyncpg` открывается на запрос и закрывается после него.

### Новый запрос

Допущение: используем POST, как у `/predict`, и query-параметр, как в сигнатуре
`simple_predict(item_id: int)` из задания. Тело JSON для этой ручки не требуется.

```sh
curl -X POST 'http://127.0.0.1:8000/simple_predict?item_id=42'
```

- `200` и JSON `true` либо `false` — тот же формат и правило, что у `/predict`.
- `400` — обязательный `item_id` отсутствует, не является целым или выходит за
  диапазон `1..2147483647` (положительный ID, помещающийся в PostgreSQL INTEGER).
- `404` и `{"detail": "Advertisement not found"}` — объявления нет в БД.
- `500` и `{"detail": "Internal server error"}` — ошибка получения данных или предсказания.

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

### Проверки ДЗ 3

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

## ДЗ 4: фоновая модерация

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
`jobs/crontab.example`; в нём указаны полные пути для этого репозитория.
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

`/predict` и `/simple_predict` пишут аудит через FastAPI `BackgroundTasks` в
`logs/predictions.jsonl`. Если сервис перезапустится сразу после ответа,
аудит-запись может потеряться: задача живёт только в памяти процесса. Поэтому
модерацию запускаем через транзакционный outbox и отдельный воркер.

Монитор пишет JSON-метрики в `logs/moderation_monitor.log`; одновременные
запуски защищены `flock`. Если БД недоступна, записывается строка с `ok=false`
и причиной ошибки. Логи не включаются в Git.

Проверка после запуска контейнеров и миграций:

```sh
python -m pytest -q
```

Тесты Kafka не требуют: producer заменяется моками. Для интеграционных
проверок API, relay и воркера нужна PostgreSQL.

## ДЗ 4: бонусные задания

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
`SELECT pg_advisory_unlock(5570746319913697614);`. Автоматическая проверка
этого же случая: `pytest -q tests/test_outbox_cleanup.py::test_cleanup_exits_immediately_if_another_session_holds_lock`.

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

## ДЗ 5: Redis и закрытие объявлений

Из папки `moderation-api` поднимите PostgreSQL, Redpanda и Redis и примените
миграцию `V003`. После установки зависимостей сервис, relay и воркер запускаются
теми же командами, что в разделе ДЗ 4.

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
