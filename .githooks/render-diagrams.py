#!/usr/bin/env python3
"""Writes patterns/diagrams.js: every patterns/**/*.puml with its SVG, rendered by the local PlantUML.

patterns/index.html loads it with a <script> tag, so the viewer needs no network and works even opened
as file://. Run by .githooks/pre-commit; only diagrams whose source changed are rendered again.
"""
import json, os, re, subprocess, sys, tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PATTERNS = ROOT / 'patterns'
OUT = PATTERNS / 'diagrams.js'
PREFIX = 'window.DIAGRAMS = '


def with_defaults(puml):   # same as the viewer: 'hide footbox' is implied unless the file says otherwise
    if re.search(r'^\s*(hide|show)\s+footbox\b', puml, re.I | re.M):
        return puml
    i = puml.rfind('@enduml')
    return puml + '\nhide footbox\n' if i < 0 else puml[:i] + 'hide footbox\n' + puml[i:]


def main():
    old = {}
    if OUT.exists():
        text = OUT.read_text(encoding='utf-8').strip()
        if text.startswith(PREFIX):
            old = json.loads(text[len(PREFIX):].rstrip(';'))
    sources = {p.relative_to(PATTERNS).with_suffix('').as_posix(): p.read_text(encoding='utf-8')
               for p in sorted(PATTERNS.rglob('*.puml'))}
    todo = [n for n, src in sources.items() if old.get(n, {}).get('puml') != src]
    svgs = {n: old[n]['svg'] for n in sources if n not in todo}
    if todo:
        with tempfile.TemporaryDirectory() as tmp:
            files = []
            for i, n in enumerate(todo):   # plain file names: PlantUML names the output after the input
                f = Path(tmp) / f'd{i}.puml'
                f.write_text(with_defaults(sources[n]), encoding='utf-8')
                files.append(f)
            r = subprocess.run(['plantuml', '-tsvg', '-charset', 'UTF-8', *map(str, files)],
                               capture_output=True, text=True)
            for i, n in enumerate(todo):
                svg = Path(tmp) / f'd{i}.svg'
                if not svg.exists():
                    sys.exit(f'PlantUML could not render {n}.puml\n{r.stdout}{r.stderr}')
                svgs[n] = svg.read_text(encoding='utf-8')
    data = {n: {'puml': sources[n], 'svg': svgs[n]} for n in sources}
    OUT.write_text(PREFIX + json.dumps(data, ensure_ascii=False, indent=0) + ';\n', encoding='utf-8')
    print(f'diagrams.js: {len(data)} diagrams, {len(todo)} rendered')


if __name__ == '__main__':
    main()
