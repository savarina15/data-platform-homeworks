# HW6: Загрузка данных в Apache Cloudberry через gpfdist

## Описание

Данные NYC taxi (100 000 строк) читаются из CSV через gpfdist и внешнюю таблицу `team37.team37_ext`.

## Архитектура

- Вход по SSH: `team37@171.22.73.82` (team-05-en)
- СУБД: Apache Cloudberry 2.2.0, хост `team-05-nn`, база `idp`
- Файловый сервер: gpfdist на `team-05-en:8081`, каталог `/srv/gpfdist`

## Подключение

```bash
ssh team37@171.22.73.82
source /usr/cloudberry-db/cloudberry-env.sh
psql -h team-05-nn -U team37 -d idp
```

## Запуск (на team-05-en, из папки hw06-cloudberry)

```bash
bash scripts/01_prepare.sh
psql -v ON_ERROR_STOP=1 -h team-05-nn -U team37 -d idp -f scripts/02_external.sql
# только после загрузки внутренней таблицы и проверки
bash scripts/03_cleanup.sh
```

## Результаты (04.12.2026)

| Проверка | Результат |
|---|---|
| current_user / current_database | team37 / idp |
| Размер CSV | 7063247 байт |
| count(*) внешней таблицы | 100000 |
| Уборка |  |

Суммы в данных хранятся в центах (`amount_cents`).
