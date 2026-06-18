# message-broker

Асинхронный брокер сообщений на Go.

## Структура

```
message-broker/
├── broker/          # Сервис-Брокер (порт 8081)
├── queue-manager/   # Менеджер Очередей (порт 8080)
├── sdk/             # Библиотека для Publisher/Subscriber
├── data/            # Хранилище: topics/*.jsonl + offsets.json
└── docker-compose.yml
```

## Запуск через Docker

```bash
docker-compose up -d
```

## Запуск локально

```bash
# Терминал 1 — Queue Manager
cd queue-manager && go run main.go

# Терминал 2 — Broker
cd broker && go run main.go
```

## Быстрая проверка

```bash
# Отправить сообщение
curl -X POST "http://localhost:8081/publish?topic=test" \
  -H "Content-Type: application/json" \
  -d '{"payload":"hello"}'

# Прочитать
curl "http://localhost:8081/fetch?topic=test&offset=0&limit=10"

# Статус
curl http://localhost:8081/status
curl http://localhost:8080/status
```
