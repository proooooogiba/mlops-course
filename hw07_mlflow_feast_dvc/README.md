# Дополнительное ДЗ по MLOps · OlistGuard

DVC фиксирует исходный архив, параметры временного разбиения и три Parquet-файла.
Feast получает исторические признаки из Parquet и обслуживает online-запросы через Redis.
Optuna подбирает параметры CatBoost по PR-AUC. MLflow сохраняет дочерние запуски
и упаковывает итоговую модель в PyFunc, которую можно загрузить по алиасу `Champion`.

## Запуск

Выполняйте команды из каталога `hw07_mlflow_feast_dvc`. Понадобятся Python 3.11,
`uv` и Docker Compose.

```bash
uv sync --locked
docker compose up --build -d --wait
```

MLflow доступен на [127.0.0.1:5001](http://127.0.0.1:5001), API MinIO — на
`127.0.0.1:9000`, консоль MinIO — на `127.0.0.1:9001`. Локальные данные
для входа в MinIO — `minio_admin` / `minio_password`. Redis использует порт
`6379`, PostgreSQL — `5432`. Первое создание образа компилирует MinIO из
зафиксированного релиза. Порт MLflow можно изменить переменной `MLFLOW_PORT`
и указать клиентам соответствующий `MLFLOW_TRACKING_URI`.

ClickHouse из предыдущих работ можно использовать для DWH/dbt. Для отдельного
стенда HW07 предусмотрен профиль `with-local-ch` с HTTP-портом `8123` и
native-портом `9009`.

## Данные и DVC

В учебном пайплайне используются заказы, клиенты, позиции и платежи версии 2
публичного датасета Olist (CC BY-NC-SA 4.0). Искусственная бинарная метка семплируется
из распределения, зависящего от суммы платежа, числа рассрочек, доли доставки и типа
оплаты. В публичном наборе отсутствуют метки мошенничества. Метрики характеризуют эту
учебную задачу. [Источник данных](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

```bash
mkdir -p dvc_pipeline/data/raw
curl --fail --location --retry 3 \
  'https://www.kaggle.com/api/v1/datasets/download/olistbr/brazilian-ecommerce?datasetVersionNumber=2' \
  -o dvc_pipeline/data/raw/olist-v2.zip
printf '%s  %s\n' \
  967e41e04fc306fe604e2a693f488995a8b41e5047418f8a5c8e4abd6deca784 \
  dvc_pipeline/data/raw/olist-v2.zip | shasum -a 256 -c - && \
  uv run --locked dvc repro dvc_pipeline/dvc.yaml
```

Архив, параметр `test_cutoff_date` и seed в `dvc_pipeline/params.yaml` задают
воспроизводимый результат. Временным отметкам без смещения присваивается UTC. Граница
по умолчанию — 1 января 2018 года. `train_fraud.parquet` и `test_fraud.parquet`
содержат заказы с метками, `customer_features.parquet` — снимки активности.
`dvc.lock` хранит хеши входов и выходов. Снимки и разбиения можно сохранить в MinIO.

```bash
export AWS_ACCESS_KEY_ID=minio_admin AWS_SECRET_ACCESS_KEY=minio_password
uv run --locked dvc push
uv run --locked dvc status --cloud
# В другом checkout с доступом к тому же MinIO:
uv run --locked dvc pull
```

## Feast и обучение

```bash
uv run --locked feast -c feature_store apply
uv run --locked python -m training.train_optuna --trials 3 --iterations 150
```

`customer_id` в Feast соответствует стабильному `customer_unique_id` Olist.
Для исторического запроса используется время за микросекунду до заказа.
Снимки обновляются при покупке и при истечении семидневного окна, TTL
FeatureView составляет 90 дней. Пропуски истории заполняются нулями
одинаково при обучении и online-скоринге.

В эксперименте `olistguard_fraud_hpo` родительский запуск
`optuna_study_master` содержит лучшую PR-AUC, метрики отдельного тестового
периода и URI PyFunc. Каждый `trial_*` сохраняет `depth`, `learning_rate`,
`l2_leaf_reg`, Average Precision по трём последовательным временным фолдам
и их среднее `val_pr_auc`. Итоговая модель обучается на всей train-части.

## Champion и online-скоринг

Передайте идентификатор родительского запуска из строки `Run ID`.

```bash
uv run --locked python -m training.promote_model <RUN_ID>
```

Для исторического примера используйте Redis, в который ещё не записывались
снимки позже оцениваемого заказа. Команда материализации заканчивается
в момент point-in-time запроса. Для последующих дат можно запускать
`feast materialize-incremental` с новой верхней границей.

```bash
ORDER_ID=d4fae577806d683110e00e18a5e181be
CUTOFF=$(uv run --locked python -m training.score_online "$ORDER_ID" --show-cutoff)
uv run --locked feast -c feature_store materialize 2018-05-30T19:32:04.999999+00:00 "$CUTOFF"
uv run --locked python -m training.score_online "$ORDER_ID"
```

Клиент объединяет признаки заказа с результатом `get_online_features`
и передаёт их в `models:/OlistGuard_FraudClassifier@Champion`.
PyFunc загружает CatBoost из артефакта и возвращает вероятности класса 1.

## Тесты

```bash
uv run --locked pytest tests/ -v
```

Тесты выполняются с временным MLflow Registry на SQLite. Они проверяют
вложенность запусков, параметры и метрики trial, регистрацию PyFunc,
повторное назначение алиаса и работу `predict_proba`.

## Результат проверки

На архиве Olist v2 получено 44 890 заказов для обучения, 53 775 для теста
и 196 760 снимков клиентской активности. Повторный `dvc repro` воспроизвёл
хеши. Три файла, восстановленные через `dvc pull` из MinIO в чистый каталог,
побайтово совпали с выходами пайплайна.

В MLflow зафиксированы три дочерних запуска. Лучший `val_pr_auc` — 0,187014.
На тестовом периоде `test_pr_auc` составил 0,170232, `test_roc_auc` — 0,648022.
Алиас `Champion` указывал на версию 1. Для примера выше все 16 признаков
совпали между историческим запросом и Redis. PyFunc вернул вероятность 0,491628.

Все пять тестов прошли. Сквозная проверка выполнена с локально запущенными
PostgreSQL 15, MinIO, Redis 7 и MLflow 3.15.1. Обе конфигурации Compose проверены
командой `docker compose config --quiet`. Запуск контейнеров на машине проверки
заблокировался на старте Docker-демона.
