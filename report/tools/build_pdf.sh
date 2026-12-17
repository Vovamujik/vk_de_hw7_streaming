#!/usr/bin/env bash
# Сборка из REPORT.md. Для переноса страницы в Markdown служит <!-- pagebreak -->.
set -euo pipefail
cd "$(dirname "$0")/../.."

pdf=report/hw7_streaming_report.pdf
sed 's/^<!-- pagebreak -->$/\\clearpage/' REPORT.md |
  pandoc --from=markdown --pdf-engine=xelatex -o "$pdf" \
    -V papersize=a4 -V geometry:margin=2cm -V fontsize=11pt -M lang=ru \
    -V mainfont="PT Serif" -V sansfont="PT Sans" -V monofont=Menlo \
    -V monofontoptions=Scale=0.85 -V colorlinks=true -V urlcolor=MidnightBlue \
    -H report/tools/pandoc-header.tex -B report/tools/titlepage.tex
echo "$pdf"
