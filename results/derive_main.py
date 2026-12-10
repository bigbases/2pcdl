"""Derive main-text artifacts from the generated tables (run after analyze.py).

- generated-v5/plot-extpg-<engine>-<in|ex>.csv : bars for Fig. extpg
  (x: 0/1/2 = 1/16/32 clients, 3 = 32 clients without group commit)
- generated-v5/plot-scale-<engine>-<series>.csv : speedup per P for Fig. scale
  (series: s3 = 3-node shared, s6 = 6-node shared, weak = 3P engine nodes)
"""
import os, re

HERE = os.path.dirname(os.path.abspath(__file__))
_G5 = os.path.join(HERE, '..', 'generated-v5')
GEN = _G5 if os.path.isdir(_G5) else os.path.join(HERE, 'generated')


def extpg():
    rows = open(os.path.join(GEN, 'tab-extpg.tex'), encoding='utf-8').read().splitlines()
    series = {}
    for l in rows:
        if '&' not in l:
            continue
        c = [x.strip() for x in l.rstrip('\\ ').split('&')]
        eng = {'Elasticsearch': 'es', 'ClickHouse': 'ch'}[c[0]]
        key = 'ex' if c[2].startswith('External') else 'in'
        x = 3 if 'no group commit' in c[2] else {'1': 0, '16': 1, '32': 2}[c[1]]
        tps = c[3].split()[0].replace(',', '')
        rec = c[5].replace(',', '')
        series.setdefault((eng, key), []).append((x, tps, tps, rec, rec))
    for (eng, key), pts in series.items():
        with open(os.path.join(GEN, f'plot-extpg-{eng}-{key}.csv'), 'w', encoding='utf-8', newline='\n') as f:
            f.write('x,tps,tpslab,rec,reclab\n')
            for p in sorted(pts):
                f.write(','.join(map(str, p)) + '\n')


def scale():
    rows = open(os.path.join(GEN, 'tab-scale.tex'), encoding='utf-8').read().splitlines()
    series = {}
    for l in rows:
        if '&' not in l:
            continue
        c = [x.strip() for x in l.rstrip('\\ ').split('&')]
        eng = {'Elasticsearch': 'es', 'ClickHouse': 'ch'}[c[0]]
        if '(shared)' in c[1]:
            key = 's' + c[1].split()[0]
        elif 'weak' in c[1]:
            key = 'weak'
        else:
            continue
        p = int(c[2])
        sp = float(re.match(r'([\d.]+)', c[5]).group(1))
        series.setdefault((eng, key), []).append((p, sp))
    for (eng, key), pts in series.items():
        with open(os.path.join(GEN, f'plot-scale-{eng}-{key}.csv'), 'w', encoding='utf-8', newline='\n') as f:
            f.write('P,speedup\n')
            for p, sp in sorted(pts):
                f.write(f'{p},{sp}\n')


if __name__ == '__main__':
    extpg()
    scale()
