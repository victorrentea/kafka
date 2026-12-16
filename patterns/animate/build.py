#!/usr/bin/env python3
"""Turns every PlantUML sequence diagram under patterns/ into an HTML page that reveals it click by click.

Usage:  python3 patterns/animate/build.py [out_dir]      (default out_dir: site/)
PlantUML command: $PLANTUML (default "plantuml"), e.g. PLANTUML="java -jar plantuml.jar"

In a .puml: every arrow and every note/divider is one click, top to bottom.
A comment line  '&  right above an arrow shows that arrow in the same click as the one before it.
"""
import html
import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
PATTERNS = HERE.parent
OUT = Path(sys.argv[1] if len(sys.argv) > 1 else PATTERNS.parent / 'site').resolve()
PLANTUML = shlex.split(os.environ.get('PLANTUML', 'plantuml'))
ARROW = re.compile(r'(-+>|<-+|-\[#?\w+\]-?>|<-?\[#?\w+\]-+)')


def slug(rel: Path) -> str:
    s = re.sub(r'[^a-z0-9]+', '-', str(rel.with_suffix('')).lower()).strip('-')
    return s + '.html'


def merge_lines(src: str) -> list[int]:
    """0-based lines of the arrows right below a '& comment."""
    lines = src.splitlines()
    out = []
    for i, line in enumerate(lines):
        if line.strip() != "'&":
            continue
        for j in range(i + 1, len(lines)):
            nxt = lines[j].strip()
            if nxt and not nxt.startswith("'"):
                if ARROW.search(nxt):
                    out.append(j)
                break
    return out


def main():
    pumls = sorted(p for p in PATTERNS.rglob('*.puml') if HERE not in p.parents)
    template = (HERE / 'player.html').read_text()
    OUT.mkdir(parents=True, exist_ok=True)
    pages = []
    with tempfile.TemporaryDirectory() as tmp:
        for folder in sorted({p.parent for p in pumls}):
            out = Path(tmp) / folder.relative_to(PATTERNS)
            out.mkdir(parents=True, exist_ok=True)
            files = [str(p) for p in pumls if p.parent == folder]
            subprocess.run([*PLANTUML, '-tsvg', '-charset', 'UTF-8', '-o', str(out), *files], check=True)
        for p in pumls:
            rel = p.relative_to(PATTERNS)
            svg_file = Path(tmp) / rel.with_suffix('.svg')
            if not svg_file.exists():
                print(f'skipped (no svg): {rel}', file=sys.stderr)
                continue
            svg = re.sub(r'^<\?xml[^>]*>', '', svg_file.read_text(encoding='utf-8'))
            if 'data-diagram-type="SEQUENCE"' not in svg:
                print(f'skipped (not a sequence diagram): {rel}', file=sys.stderr)
                continue
            pages.append((rel, svg, merge_lines(p.read_text(encoding='utf-8'))))

    names = {}
    for rel, _, _ in pages:   # unique file names: different .puml may slug the same
        base, n = slug(rel), 1
        while names.get(rel) is None and base in names.values():
            n += 1
            base = slug(rel)[:-5] + f'-{n}.html'
        names[rel] = base
    slug_of = names.get

    for i, (rel, svg, merges) in enumerate(pages):
        page = (template
                .replace('{{TITLE}}', html.escape(str(rel.with_suffix(''))))
                .replace('{{PREV}}', slug_of(pages[i - 1][0]) if i > 0 else '')
                .replace('{{NEXT}}', slug_of(pages[i + 1][0]) if i + 1 < len(pages) else '')
                .replace('{{MERGE}}', json.dumps(merges))
                .replace('{{SVG}}', svg))
        (OUT / slug_of(rel)).write_text(page, encoding='utf-8')

    items, folder = [], None
    for rel, _, _ in pages:
        if rel.parent != folder:
            folder = rel.parent
            if str(folder) != '.':
                items.append(f'</ul><h2>{html.escape(str(folder))}/</h2><ul>')
        items.append(f'<li><a href="{slug_of(rel)}">{html.escape(rel.stem)}</a></li>')
    (OUT / 'index.html').write_text(f'''<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Messaging patterns, step by step</title>
<style>body{{font-family:system-ui,sans-serif;max-width:760px;margin:32px auto;padding:0 16px;color:#222}}
li{{margin:4px 0}} a{{color:#36c;text-decoration:none}} a:hover{{text-decoration:underline}} h2{{margin-top:28px;font-size:18px}}</style>
</head><body><h1>Messaging patterns, step by step</h1>
<p>Open a diagram, then click (or press →) to see the next message.</p>
<ul>{"".join(items)}</ul></body></html>''', encoding='utf-8')
    print(f'{len(pages)} diagrams -> {OUT}')


if __name__ == '__main__':
    main()
