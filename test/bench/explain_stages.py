"""The stages an EXPLAIN of skein lists in its gather boxes, one cell per line, a line of dashes after each box.

    python3 -I explain_stages.py <EXPLAIN output, box mode>
"""
import re
import sys

lines = open(sys.argv[1], encoding="utf-8").read().split("\n")
for i, line in enumerate(lines):
    match = re.search(r"│ Stage 0:", line)
    if not match:
        continue
    column = match.start()
    for cell_line in lines[i:]:
        if len(cell_line) <= column or cell_line[column] != "│":
            break
        end = cell_line.find("│", column + 1)
        cell = cell_line[column + 1:end].strip()
        if not cell:
            break
        print(cell)
    print("----")
