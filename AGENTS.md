# Bifrost в Labpics

Рабочая ветка — `labpics`. Общие инструкции находятся в [agents-config](https://github.com/Labpics-Team/agents-config/blob/main/AGENTS.md). Этот файл помогает найти устройство форка и рабочие команды.

## Где менять

| Область | Источник |
|---|---|
| Поток запроса, очереди, provider adapters, MCP | `core/` |
| Конфигурация, хранилища и общие сервисы | `framework/` |
| Маршрутизация, governance, semantic cache | `plugins/` |
| HTTP API, middleware, dashboard auth | `transports/bifrost-http/` |
| Dashboard | `ui/` — React, TanStack Router, RTK Query |
| Публичная конфигурация | `transports/config.schema.json` |
| API и пользовательская справка | `docs/` |

[FORK.md](FORK.md) описывает сохранённые отличия и обновление upstream. База и проверки форка объявлены в [ci/verification.json](ci/verification.json).

## Разработка и проверка

Работай с локальными модулями workspace: опубликованные модули upstream не проверяют этот форк.

```sh
python3 ci/verify.py workspace
make build LOCAL=1
```

Команды отдельных проверок находятся в `Makefile` и рядом с соответствующими тестами. Для dashboard auth и management API уже есть Go-тесты зарегистрированных маршрутов, middleware и локальных хранилищ без ключей провайдеров. Provider harness нужен для взаимодействия с провайдерами и SDK; реальные платные вызовы выполняются в согласованном бюджете. UI проверяется на работающем экране.

## Границы, важные при изменении

- OpenAI converters используются несколькими provider adapters. Учитывай реальные маршруты затронутого поля или события, включая потоковые ответы.
- `BifrostContext` и pooled objects переиспользуются: сохраняй владение, отмену и очистку состояния между запросами. Данные, растущие с потоком, принадлежат менеджеру потока, а не переиспользуемому context.
- Публичные URL учитывают `server.base_path` через существующие helpers. UI использует готовые entity/provider/model selectors и i18n-инструменты из `ui/`.
- Изменение конфигурации согласуется со schema и потребителями; актуальные поля и интерфейсы читай из кода.

Merge в `labpics` запускает проверки форка. Выпуск и включение работающей версии принадлежат [Infra](https://github.com/Labpics-Team/labpics-infra/tree/main/services/bifrost): там закрепляются исходная версия и образ.
