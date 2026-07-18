# Мультиагентная система рекомендаций

Распределённая система, в которой Python-оркестратор раздаёт задачи Go-агентам
через брокер NATS. Предметная область — рекомендации: по пользователю
находятся похожие на него, чтобы затем предложить контент по их вкусам.

- **Студент:** Сергейчева Анастасия Сергеевна
- **Группа:** 221331
- **Вариант:** 4 — система рекомендаций (средняя сложность)
- **Выполнены задания:** 1–10

| № | Задание | Где смотреть |
|---|---|---|
| 1 | Определение агентов и ролей | [docs/task01_agents.md](docs/task01_agents.md) |
| 2 | Прототип агента на Go | `agent/` |
| 3 | Оркестратор на Python | `orchestrator/orchestrator.py` |
| 4 | Коммуникация через NATS | `docker-compose.yml`, `tests/test_task_04_delivery.py` |
| 5 | Логирование и мониторинг | `agent/metrics.go`, `setup_logging` в оркестраторе |
| 6 | Обработка ошибок и таймаутов | `send_task_with_retry` |
| 7 | Несколько агентов одного типа | `tests/test_task_07_balancing.py` |
| 8 | REST API | `orchestrator/api.py` |
| 9 | Тестирование системы | `agent/*_test.go`, `tests/` |
| 10 | Документирование архитектуры | [docs/task10_architecture.md](docs/task10_architecture.md) |

---

## Структура

```
mitp/lab13/
├── agent/                  # Go-агент "поиск похожих пользователей"
│   ├── similar.go          # чистая логика: косинусное сходство, разбор задачи
│   ├── main.go             # подписка на NATS, graceful shutdown
│   ├── metrics.go          # счётчики и настройка логгера
│   ├── catalog.json        # оценки пользователей
│   └── Dockerfile          # многоэтапная сборка в scratch
├── orchestrator/
│   ├── orchestrator.py     # отправка задач, таймауты, повторы, метрики
│   └── api.py              # REST API на FastAPI
├── tests/                  # pytest: интеграция на живом NATS + моки
├── docs/                   # роли агентов и архитектура с диаграммами
└── docker-compose.yml      # NATS + агенты в общей сети
```

## Требования

- Go 1.26+
- Python 3.10+ с `nats-py`, `fastapi`, `uvicorn`, `pytest`, `pytest-asyncio`
- Docker с `docker compose` — либо локальный бинарь `nats-server`

```bash
pip install -r requirements.txt
```

---

## Запуск

### Вариант 1 — Docker (как в задании 4)

```bash
docker compose up -d --build
docker compose ps                      # nats должен стать healthy
docker compose up -d --scale agent=3   # задание 7: три экземпляра агента
docker compose down -v
```

Брокер слушает `localhost:4222`, мониторинг — `localhost:8222/healthz`.

### Вариант 2 — без Docker

Брокер ставится одним бинарём:

```bash
go install github.com/nats-io/nats-server/v2@latest
nats-server -a 127.0.0.1 -p 4222
```

Агент (в отдельном терминале, можно запустить несколько):

```bash
cd agent
go build -o ../bin/agent .
NATS_URL=nats://127.0.0.1:4222 ../bin/agent -id agent-1 -log ../logs/agent-1.log
```

Оркестратор и REST API:

```bash
NATS_URL=nats://127.0.0.1:4222 uvicorn api:app --app-dir orchestrator --port 8000
```

## REST API

| Метод | Путь | Назначение |
|---|---|---|
| `GET` | `/health` | Живость самого API |
| `GET` | `/stats` | Счётчики задач: sent / succeeded / failed / retried |
| `POST` | `/recommendations/similar` | Найти похожих пользователей |

```bash
curl -X POST http://localhost:8000/recommendations/similar \
     -H "Content-Type: application/json" \
     -d '{"user_id": "u1", "top_n": 3}'
```

```json
{
  "user_id": "u1",
  "agent": "agent-2",
  "neighbours": [
    { "user_id": "u2", "similarity": 0.9912 },
    { "user_id": "u7", "similarity": 0.8388 },
    { "user_id": "u4", "similarity": 0.4048 }
  ]
}
```

Коды ошибок: `422` — задача невыполнима (например, неизвестный пользователь),
`503` — ни одного живого агента, `504` — агент не ответил за отведённое время.
Интерактивная документация: <http://localhost:8000/docs>.

## Переменные окружения

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `NATS_URL` | `nats://127.0.0.1:4222` | Адрес брокера для агента и оркестратора |
| `AGENT_TIMEOUT` | `5.0` | Таймаут ожидания ответа агента, секунды |
| `LOG_FILE` | — | Файл логов API (по умолчанию только консоль) |

Флаги агента: `-id` (имя экземпляра), `-catalog` (путь к каталогу оценок),
`-log` (файл логов).

## Тесты

```bash
cd agent && go test ./...     # логика агента, метрики, логирование
cd .. && python -m pytest     # интеграция и моки
```

Итог: Go — `ok`; Python — **45 тестов**.

Интеграционные тесты сами поднимают `nats-server` на свободном порту и
собирают агента. Если бинаря `nats-server` нет, они пропускаются с пояснением,
а быстрые тесты на моках (`tests/test_task_09_mocks.py`) работают всегда.

## Как устроена система

Коротко: клиент → FastAPI → оркестратор → NATS → один из агентов очереди
`similar-workers` → ответ обратно по той же цепочке. Повтор делается только
при временных сбоях (нет ответа, нет подписчиков), не более трёх попыток.
Подробные диаграммы и контракты данных — в
[docs/task10_architecture.md](docs/task10_architecture.md), роли и
бизнес-правила агентов — в [docs/task01_agents.md](docs/task01_agents.md).
