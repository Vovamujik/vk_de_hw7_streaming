#!/usr/bin/env bash
# Каждый запуск использует отдельный том Kafka и новое имя таблицы.
set -euo pipefail
cd "$(dirname "$0")"
tag="$(date +%Y%m%d_%H%M%S)"
export RUN_DIR="runs/$tag"
export HW7_NAME="${HW7_NAME:-go_answers_$tag}"
export COMPOSE_PROJECT_NAME="vk7-$tag"
mkdir -p "$RUN_DIR/logs"
log="$RUN_DIR/logs"
echo "Результаты в $RUN_DIR. Таблица streaming.$HW7_NAME. Kafka $COMPOSE_PROJECT_NAME."
uv sync --frozen
ollama show qwen3:1.7b >/dev/null
{
  date
  uv run --frozen python --version
  docker compose version
  ollama --version
  ollama list | grep 'qwen3:1.7b'
  uv run --frozen python -c 'import pyiceberg,pyarrow,confluent_kafka; print("pyiceberg",pyiceberg.__version__,"pyarrow",pyarrow.__version__,"confluent-kafka",confluent_kafka.__version__)'
} > "$log/versions.log"
uv run --frozen python -m stream.data | tee "$log/prepare.log"
docker compose up -d --wait 2>&1 | tee "$log/docker.log"
uv run --frozen python -m stream.broker | tee "$log/topics.log"
docker compose exec -T kafka kafka-topics --bootstrap-server localhost:29092 \
  --describe --topic 'vacancies|answers' | tee -a "$log/topics.log"
uv run --frozen python -u -m stream.experiment --baseline | tee "$log/baseline.log"
uv run --frozen python -u -m stream.experiment | tee "$log/experiment.log"
uv run --frozen python -u -m stream.run 2>&1 | tee "$log/run.log"
uv run --frozen python -u -m stream.verify | tee "$log/verify.log"
uv run --frozen python -m stream.stats | tee "$RUN_DIR/results/metrics.json"
echo "После проверки остановите брокер командой docker compose -p $COMPOSE_PROJECT_NAME down"
