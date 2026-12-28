#!/usr/bin/env python3
"""Audit source references and local document links without building 3FS."""
from pathlib import Path
from collections import defaultdict
from urllib.parse import unquote
import re
import unicodedata

ROOT = Path(__file__).resolve().parents[2]
FILES = [p for p in (ROOT/'src').rglob('*') if p.is_file()]
NAMES = defaultdict(list)
for p in FILES:
    NAMES[p.name].append(p)

def slug(s):
    s = re.sub(r'<[^>]*>', '', s).replace('`','').replace('*','').lower()
    return ''.join(c for c in s if not unicodedata.category(c).startswith(('P','S')) or c in '-_').replace(' ','-')

def headings(text):
    fenced = False
    result = []
    for line in text.splitlines():
        if line.startswith('```'):
            fenced = not fenced
        if not fenced and re.match(r'^#{1,6} ',line):
            result.append(slug(re.sub(r'^#+ ', '',line)))
    return set(result)

def audit():
    errors = []
    rows = []
    for doc in sorted((ROOT/'docs').glob('*.md')):
        text = doc.read_text()
        refs = re.findall(r'`([^`\n]*?\.(?:rs|cc|cpp|h)(?:/\.(?:cc|cpp|h))?)(?::(\d+)(?:[-–](\d+))?)?`', text)
        checked = 0
        ambiguous = 0
        for name, first, last in refs:
            if ' ' in name or name.startswith('.'):
                continue
            ext = re.fullmatch(r'(.*)\.(h|cc|cpp)/\.(h|cc|cpp)',name)
            paths = [ext[1]+'.'+ext[2], ext[1]+'.'+ext[3]] if ext else [name]
            for path in paths:
                exact = ROOT/path
                found = [exact] if exact.is_file() else NAMES.get(Path(path).name, [])
                if not found:
                    errors.append(f'{doc.name}: source missing: {path}')
                elif len(found) == 1:
                    checked += 1
                    if first:
                        maximum = int(last or first)
                        count = len(found[0].read_text(errors='replace').splitlines())
                        if maximum > count:
                            errors.append(f'{doc.name}: {path}:{maximum} beyond {count}')
                else:
                    ambiguous += 1
        prose = re.sub(r'```.*?```', '', text, flags=re.S)
        prose = re.sub(r'`[^`]*`', '', prose)
        for _, dest in re.findall(r'\[([^\]]+)\]\(([^)]+)\)',prose):
            if re.match(r'\w+://',dest):
                continue
            path, _, anchor = dest.partition('#')
            target = doc.parent/unquote(path) if path else doc
            if not target.exists():
                errors.append(f'{doc.name}: local link missing: {dest}')
            elif anchor and target.suffix == '.md' and unquote(anchor) not in headings(target.read_text()):
                errors.append(f'{doc.name}: heading missing: {dest}')
        rows.append((doc.name,checked,ambiguous))
    for name,checked,ambiguous in rows:
        print(f'{name}: {checked} source references checked; {ambiguous} require context')
    for error in errors:
        print('ERROR:',error)
    print(f'{len(rows)} documents; {sum(r[1] for r in rows)} source references; {len(errors)} errors')
    return errors

if __name__ == '__main__':
    raise SystemExit(bool(audit()))
