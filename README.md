# tip-prediction-e2e

MLOps-проект:   
— Kafka  
— обучение регрессии   
— экспорт ONNX  
— BentoML REST API  
— нагрузочное тестирование  
— мониторинг Prometheus/Grafana.  

## 1) Формулировка ML-задачи

**Задача:** регрессия (предсказание чаевых `tip` как непрерывной величины).

- **Датасет:** `tips.csv` ([source](https://raw.githubusercontent.com/mwaskom/seaborn-data/master/tips.csv))
- **Целевая переменная:** `tip`
- **Признаки:** `total_bill`, `sex`, `smoker`, `day`, `time`, `size`
- **Объем данных:** в Kafka публикуется весь датасет `tips.csv`.

## 2) Архитектура

- `src/producer.py` — скачивает `tips.csv` и отправляет весь датасет в Kafka topic `tips`
- `src/train_from_kafka.py` — читает все доступные сообщения из Kafka (до idle timeout), обучает `LinearRegression` в `sklearn` pipeline, сохраняет:
  - `artifacts/model.joblib`
  - `artifacts/model.onnx`
- `service.py` — BentoML-сервис, который загружает `artifacts/model.onnx` через `onnxruntime` и отдает REST API:
  - `POST /predict`
  - `GET /metrics` (встроенный endpoint BentoML в формате Prometheus)
- `locustfile.py` — нагрузочный тест endpoint `/predict`
- `monitoring/` — конфиг Prometheus + provisioning Grafana dashboard

## 3) Запуск через Docker Compose (рекомендуется)

Требования:
- Docker Desktop
- Включенный WSL2 backend в Docker Desktop

В WSL (Ubuntu):

```bash
cd /mnt/c/Users/Diosa/Desktop/Master/2/MLOps/tip-prediction-e2e
docker compose up --build
```

Если ошибка `error getting credentials` при pull базового образа Python:

```bash
docker logout
rm -f ~/.docker/config.json
docker pull python:3.11-slim
docker compose up --build
```

После старта:
- BentoML API: `http://localhost:3000`
- Prometheus: `http://localhost:9090`
- Grafana: `http://localhost:3001` (логин/пароль по умолчанию: `admin/admin`)

## 4) Проверка REST API

Пример запроса:

```bash
curl -X POST "http://localhost:3000/predict" \
  -H "Content-Type: application/json" \
  -d '{
    "payload": {
      "records": [
        {
          "total_bill": 16.99,
          "sex": "Female",
          "smoker": "No",
          "day": "Sun",
          "time": "Dinner",
          "size": 2
        }
      ]
    }
  }'
```

Пример ответа:

```json
{"predictions": [2.735654592514038]}
```

## 5) Нагрузочное тестирование

### Вариант A (web UI)

```bash
locust -f locustfile.py --host http://localhost:3000
```

Откройте `http://localhost:8089`, задайте число пользователей и spawn rate.

### Вариант B (headless)

```bash
locust -f locustfile.py --host http://localhost:3000 \
  --users 30 --spawn-rate 5 --run-time 1m --headless
```

## 6) Мониторинг

- Prometheus скрапит `tip_service:3000/metrics`
- Grafana автоматически подхватывает datasource и dashboard:
  - RPS (`rate(tip_predict_requests_total[1m])`)
  - p95 latency (`histogram_quantile(...)`)
- Важно: метрики появятся только после запросов к `POST /predict` (или после запуска Locust).

## 7) Локальный запуск без Docker (опционально)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Потребуется локальный Kafka. Далее:

```bash
python3 src/producer.py
python3 src/train_from_kafka.py
bentoml serve service:TipService --host 0.0.0.0 --port 3000
```

## 8) Структура проекта

```text
.
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── service.py
├── src
│   ├── producer.py
│   └── train_from_kafka.py
├── monitoring
│   ├── prometheus.yml
│   └── grafana
│       └── provisioning
│           ├── datasources
│           └── dashboards
└── locustfile.py
```
