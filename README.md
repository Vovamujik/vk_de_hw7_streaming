# ДЗ 7. Потоковая обработка Go-вакансий

150 объявлений из `silver.go_vacancies` проходят через Kafka и локальную Qwen3 1.7B. Ответы о грейде и формате работы записываются в `streaming.go_answers` в каталоге Iceberg из ДЗ 6.

[Отчёт PDF](report/hw7_streaming_report.pdf) · [Текст отчёта](REPORT.md) · [Ответы для следующего ДЗ](results/answers.csv) · [Метрики](results/metrics.json)

## Что проверить без Kafka и модели

В репозитории сохранены [выборка с хешами описаний](results/selection.csv), [два](results/baseline.csv) [эксперимента](results/experiment.csv), [контрольная разметка](reference.csv), [замеры лага](results/lag.csv) и [журналы](logs/). Чтобы пересчитать метрики по этим файлам и проверить последовательность ID до и после SIGKILL, достаточно Python 3.12–3.14. Выполните из корня проекта.

```bash
python3 -m stream.stats .
```

## Повторить весь прогон

Нужны Docker с Compose, uv, запущенная Ollama, свободный порт 19092 и доступный для записи каталог [ДЗ 6](https://github.com/Vovamujik/vk_de_hw6_iceberg_lakehouse). По умолчанию это `~/Documents/vk6/warehouse`. Простого копирования `catalog.db` на другой компьютер недостаточно из-за абсолютных путей Iceberg. На новой машине сначала соберите bronze и silver по инструкции ДЗ 6.

```bash
export HW6_WAREHOUSE="$HOME/Documents/vk6/warehouse"
ollama pull qwen3:1.7b
bash run.sh
```

Скрипт создаёт отдельный проект Docker Compose и таблицу `streaming.go_answers_<дата>_<время>`. Для фиксированного имени можно задать `HW7_NAME`, например `go_answers`, если таблицы ещё нет. Существующие таблицы не перезаписываются. Все локальные материалы нового прогона, включая полные описания, попадают в `runs/<дата>_<время>/`. Каталоги `logs/` и `results/` в корне содержат исходный прогон для отчёта.

В середине прогона сценарий сам завершит процесс модели сигналом SIGKILL, подождёт 120 секунд и запустит процесс в той же группе. Если за это время счётчик остановился на 75, всё идёт по плану. После проверки выполните команду `docker compose -p ИМЯ_ПРОЕКТА down`, которую напечатает скрипт. Том Kafka останется на диске.

## Как устроен код

| Модуль в `stream/` | Назначение |
|---|---|
| `data.py` | Чтение снимка silver, сортировка, дедупликация, первые 150 строк |
| `experiment.py`, `model.py` | Запросы к Ollama, полные описания и части, два варианта промпта |
| `broker.py` | Топики, проверка ключа и [JSON-схем](schemas/) |
| `producer.py` | Отправка каждой вакансии с подтверждением |
| `decision.py` | Инференс, транзакционная публикация ответа и фиксация offset |
| `sink.py` | Запись в Iceberg по пять ответов, затем подтверждение в Kafka |
| `run.py` | Запуск процессов, замеры и принудительная остановка |
| `verify.py` | Повторное чтение двух топиков и снимка Iceberg, экспорт и проверка CSV |
| `stats.py` | Пересчёт метрик из файлов |

## Проверки и сборка отчёта

```bash
uv run --frozen python -m unittest discover -s tests -v
uv run --frozen python -m stream.stats .
```

Для пересборки графика и PDF из сохранённых данных нужны matplotlib, Pandoc, XeLaTeX и шрифты PT Serif, PT Sans, Menlo. Новый запуск потока сохраняет результаты отдельно и автоматически не меняет текст отчёта.

```bash
uv run --with matplotlib python report/tools/plot.py
bash report/tools/build_pdf.sh
```
