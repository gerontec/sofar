#!/usr/bin/env python3
"""Most extreme grid value of the current day from ortsnetz-auslastung.de, for the heissa.de sitemap.

Runs hourly on heissa (cron, www-data). Queries /v1/statistics per state/canton (DE, AT, CH), keeps the
samples since local midnight and picks the single value that is furthest outside normal, rated as a
traffic light:
  voltage   (l1..l3 mean, mean-of-min, mean-of-max): limits from the site's own /v1/config scale
            (green 218..242 V, yellow outside, red <= 207 or >= 253 V)
  frequency (mean over the region's sites): green |f-50| < 0.1 Hz, yellow >= 0.1, red >= 0.2 Hz
            (0.2 Hz = primary control reserve fully activated; the site itself names no limits)
A value only counts if at least MIN_SITES devices reported it in that 5-minute sample, so one odd device
cannot decide the result. Writes OUT atomically; on total failure the old file stays and exit code is 1.

Comparison value: the user's own Sofar inverter in Lenggries (wagodb.inverter_data, device_id '1', on the
Pi kellertreppe 10.8.0.6; credentials read from the existing /var/www/web1/config.php). Rated the same way:
the own value in the same quantity and direction as the regional extreme, plus the own worst value of the
day if that is a different one and not green. Own values are single readings (~every 5 min), the
regional ones are 5-minute means over several sites.
"""
import json
import os
import re
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from datetime import datetime
from zoneinfo import ZoneInfo

BASE = 'https://www.ortsnetz-auslastung.de'
OUT = '/var/lib/ortsnetz-extrem/heute.json'
MIN_SITES = 3
PAUSE = 1.0
UA = {'User-Agent': 'heissa.de-sitemap/1.0 (daily extreme value, hourly)'}
TZ = ZoneInfo('Europe/Berlin')
F_NOM, F_YELLOW, F_RED = 50.0, 0.1, 0.2
WEB1_CONFIG = '/var/www/web1/config.php'   # $db_host/$db_name/$db_user/$db_pass of the web1 inverter pages
OWN_DEVICE = '1'
OWN_LABEL = '83661'   # shown as "Vergleich: 83661" (user 2026-12-07)


def get(path, **params):
    url = BASE + path + ('?' + urllib.parse.urlencode(params) if params else '')
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=30) as r:
        return json.load(r)


def voltage_rating(u, scale):
    """Score 1.0 = at the warning limit, level green/yellow/red from the site's scale."""
    nominal = (scale['warningLow'] + scale['warningHigh']) / 2
    if u < nominal:
        score = (nominal - u) / (nominal - scale['warningLow'])
        level = 'rot' if u <= scale['criticalLow'] else 'gelb' if u < scale['warningLow'] else 'gruen'
    else:
        score = (u - nominal) / (scale['warningHigh'] - nominal)
        level = 'rot' if u >= scale['criticalHigh'] else 'gelb' if u > scale['warningHigh'] else 'gruen'
    return score, level


def frequency_rating(f):
    dev = abs(f - F_NOM)
    return dev / F_YELLOW, 'rot' if dev >= F_RED else 'gelb' if dev >= F_YELLOW else 'gruen'


def own_today(midnight, scale):
    """Own Sofar readings since midnight: list of (kind, value, unit, digits, score, level, at)."""
    import pymysql
    cfg = open(WEB1_CONFIG, encoding='utf-8').read()
    var = lambda name: re.search(r"\$" + name + r"\s*=\s*'([^']*)'", cfg).group(1)
    con = pymysql.connect(host=var('db_host'), user=var('db_user'), password=var('db_pass'),
                          database=var('db_name'), connect_timeout=10, read_timeout=30)
    with con, con.cursor() as cur:
        cur.execute("SELECT timestamp, Frequency_Grid, Voltage_Phase_R, Voltage_Phase_S, Voltage_Phase_T "
                    "FROM inverter_data WHERE device_id = %s AND timestamp >= %s ORDER BY timestamp",
                    (OWN_DEVICE, midnight.replace(tzinfo=None)))
        rows = cur.fetchall()
    out = []
    for ts, f, *phases in rows:
        at = ts.replace(tzinfo=TZ).isoformat()
        if f and 45 < f < 55:  # 0/NULL = no reading
            out.append(('Netzfrequenz', round(f, 2), 'Hz', 2, *frequency_rating(f), at))
        for name, u in zip(('L1', 'L2', 'L3'), phases):
            if u and 150 < u < 300:
                out.append((f'Spannung {name}', round(u, 1), 'V', 1, *voltage_rating(u, scale), at))
    return out


def own_summary(readings, best, scale):
    """Own value matching the regional extreme (same quantity, same direction) and the own worst value."""
    if not readings:
        return None
    def pack(r):
        return {'kind': r[0], 'value': r[1], 'unit': r[2], 'digits': r[3], 'score': round(r[4], 3),
                'level': r[5], 'at': r[6]}
    worst = max(readings, key=lambda r: r[4])
    match = None
    if best:
        freq = best['unit'] == 'Hz'
        same = [r for r in readings if (r[2] == 'Hz') == freq]
        nominal = F_NOM if freq else (scale['warningLow'] + scale['warningHigh']) / 2
        if same:
            match = (min if best['value'] < nominal else max)(same, key=lambda r: (r[1], r[6]))
    return {'label': OWN_LABEL, 'readings': len(readings), 'match': pack(match) if match else None,
            'worst': pack(worst)}


def main():
    scale = get('/v1/config')['scale']['L1']
    regions = get('/v1/statistics/regions')['countries']
    midnight = datetime.now(TZ).replace(hour=0, minute=0, second=0, microsecond=0)
    best, ok, failed, per_region = None, 0, 0, []
    for country in regions:
        for state in country['states']:
            time.sleep(PAUSE)
            try:
                data = get('/v1/statistics', period='24h', country=country['code'], state=state,
                           voltage_details='true')
            except Exception as e:  # one region failing must not stop the others
                print(f'{country["code"]} {state}: {e}', file=sys.stderr)
                failed += 1
                continue
            ok += 1
            reg = {'country': country['code'], 'region': state, 'sites': 0, 'worst': None,
                   'f_min': None, 'u_min': None, 'u_max': None}
            for s in data.get('samples', []):
                at = datetime.fromisoformat(s['at'].replace('Z', '+00:00')).astimezone(TZ)
                if at < midnight:
                    continue
                cands = []
                if s.get('grid_frequency_hz') is not None and s.get('source_count', 0) >= MIN_SITES:
                    cands.append(('Netzfrequenz', s['grid_frequency_hz'], 'Hz', 3, s['source_count'],
                                  *frequency_rating(s['grid_frequency_hz'])))
                for ph in ('l1', 'l2', 'l3'):
                    k = f'{ph}_v'
                    if s.get(k) is not None and s.get('source_count', 0) >= MIN_SITES:
                        cands.append((f'Spannung {ph.upper()} (Mittel)', s[k], 'V', 1, s['source_count'],
                                      *voltage_rating(s[k], scale)))
                    n = s.get(f'{k}_range_source_count') or 0
                    for suffix, name in (('_min', 'Minimum'), ('_max', 'Maximum')):
                        if s.get(k + suffix) is not None and n >= MIN_SITES:
                            cands.append((f'Spannung {ph.upper()} ({name})', s[k + suffix], 'V', 1, n,
                                          *voltage_rating(s[k + suffix], scale)))
                for kind, value, unit, digits, sites, score, level in cands:
                    v = {'kind': kind, 'value': round(value, digits), 'unit': unit, 'digits': digits,
                         'score': round(score, 3), 'level': level, 'sites': sites,
                         'country': country['code'], 'region': state, 'at': at.isoformat()}
                    reg['sites'] = max(reg['sites'], sites)
                    if reg['worst'] is None or score > reg['worst']['score']:
                        reg['worst'] = v
                    if best is None or score > best['score']:
                        best = v
                    # per-region lowest frequency, lowest and highest voltage (any of the voltage series)
                    for key, better in (('f_min', lambda a, b: a < b),) if unit == 'Hz' else \
                            (('u_min', lambda a, b: a < b), ('u_max', lambda a, b: a > b)):
                        if reg[key] is None or better(v['value'], reg[key]['value']):
                            reg[key] = v
            if reg['worst']:
                per_region.append(reg)
    if not ok:
        sys.exit(f'all {failed} region queries failed, old file kept')
    try:
        own = own_summary(own_today(midnight, scale), best, scale)
    except Exception as e:  # own data missing must not hide the regional value
        print(f'own Sofar data: {e}', file=sys.stderr)
        own = None
    result = {'computed': datetime.now(TZ).isoformat(timespec='seconds'), 'day': midnight.date().isoformat(),
              'regions_ok': ok, 'regions_failed': failed, 'min_sites': MIN_SITES, 'extreme': best, 'own': own,
              'regions': sorted(per_region, key=lambda r: -r['worst']['score']),
              'limits': {'voltage': scale, 'frequency_hz': {'yellow': F_YELLOW, 'red': F_RED}},
              'source': BASE + '/statistics'}
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=os.path.dirname(OUT), prefix='.heute.')
    with os.fdopen(fd, 'w') as fh:
        json.dump(result, fh, ensure_ascii=False, indent=1)
    os.chmod(tmp, 0o644)
    os.replace(tmp, OUT)


if __name__ == '__main__':
    main()
