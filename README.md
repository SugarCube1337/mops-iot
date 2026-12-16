# MOPS — IoT-сервис

Симулятор отправляет показания в FastAPI. Контроллер проверяет пакеты, сохраняет их в MongoDB и передаёт через RabbitMQ обработчику правил. Для устройства № 42 каждое `A > 5` вызывает оповещение `instant`, а десятое превышение подряд дополнительно вызывает `sustained` один раз за серию.

## Быстрый запуск

Для запуска нужен Docker с Compose и Linux-контейнерами. Выполните обе команды из корня проекта.

```sh
docker compose up --build --wait
docker compose run --rm demo
```

Ожидаемый результат — `PASS`, 13 пакетов, 11 мгновенных оповещений и одно длящееся. В [Swagger UI](http://localhost:8000/docs) можно отправить собственный пакет. Для Compass используйте `mongodb://127.0.0.1:27017/iot`.

## Полный стенд

```sh
docker compose --profile full up -d --build
```

Команда включает симулятор, [Grafana](http://localhost:3000), Prometheus, PostgreSQL и ELK. По умолчанию работают 100 устройств с частотой 1 Гц. Настройки приведены в [.env.example](.env.example).

Для остановки с сохранением данных выполните `docker compose --profile full down`.

[Архитектура](docs/architecture.svg), [Отчёт](docs/report.docx), [Тесты и демонстрация](docs/demo.md)
