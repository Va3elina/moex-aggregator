#!/bin/bash
# mkwork.sh slug period "Компания" — раскладка отчёта в de/<slug>/work/<period>/
cd /Users/vadim/PyCharmMiscProject/MOEX/research/fundamental_theses
s=$1; p=$2; n=$3; d=de/$s/work/$p; mkdir -p $d
f=$(ls de/$s/raw/$p/report__* 2>/dev/null | grep -v superseded | head -1); [ -z "$f" ] && { echo "$s $p нет отчёта"; exit; }
[ -s $d/layout.json ] || LAYOUT_NO_OCR=1 python3 calc/layout.py "$f" > $d/layout.json
pdftotext -layout "$f" $d/text.txt
printf '{"company":"%s","period":"%s","file":"%s"}' "$n" "$p" "$(basename "$f")" > $d/meta.json
echo "$s $p $(python3 -c "import json;print(len(json.load(open('$d/layout.json'))))") ячеек"
