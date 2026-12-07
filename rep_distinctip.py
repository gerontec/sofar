#!/usr/bin/env python3
"""Distinct client IPs per heissa.de subdomain (Apache logs on heissa), grouped by subdomain.

Runs on the HP notebook: the counting runs on heissa over ssh (logs are only readable there) and
reuses heissa:~/python/apache_daily_report.py (site map, log reader, human/bot classification),
so the numbers match the 06:00 daily mail. Only the aggregate per subdomain comes back.

Per subdomain: distinct IPs, of them human / bot / own / internal, requests, first and last request.
Logs that write the host name (%V, e.g. the dell subdomains) are split per host; logs shared by
several names without a host field (e.g. heissa.de + www + vpn, the Lenggries alias list,
the *.heissa.de catch-all ki-sites) appear as one line under their vhost name.

Usage:
  rep_distinctip.py                    # last 30 days (all log rotations; heissa keeps 35 since 2026-12-07)
  rep_distinctip.py --hours 6
  rep_distinctip.py --days 7           # last 7 days
  rep_distinctip.py --day 2026-12-02   # one calendar day
  rep_distinctip.py --sort ips|human|req|name   (default: human, then ips)
  rep_distinctip.py --csv              # machine-readable
  rep_distinctip.py --all              # also subdomains with 0 human visitors (hidden by default)
"""
import argparse
import json
import subprocess
import sys

HOST = 'heissa.de'

REMOTE = r'''
import glob, json, os, re, sys
from collections import defaultdict
from datetime import datetime, timedelta
sys.path.insert(0, '/home/gh/python')
import apache_daily_report as A

def read_all(base, start, end):
    """Like A.read_site, but over ALL rotations (log, .1, .2.gz ... .N.gz), not only up to .3."""
    p0 = os.path.join(A.LOGDIR, base)
    rot = [p for p in glob.glob(glob.escape(p0) + '.*') if re.fullmatch(r'\.\d+(\.gz)?', p[len(p0):])]
    for p in [p0] + sorted(rot, key=lambda p: int(p[len(p0):].split('.')[1])):
        if not os.path.exists(p) or datetime.fromtimestamp(os.path.getmtime(p)).astimezone() < start:
            continue  # file ends before window
        with A.open_log(p) as fh:
            for line in fh:
                m = A.RX.match(line)
                if not m:
                    continue
                vh, ip, ts, meth, path, st, ref, ua = m.groups()
                try:
                    t = datetime.strptime(ts, '%d/%b/%Y:%H:%M:%S %z')
                except ValueError:
                    continue
                if start <= t < end:
                    yield vh, t, ip, path or '', int(st), ua or '-'

start = datetime.fromisoformat(sys.argv[1]); end = datetime.fromisoformat(sys.argv[2])
groups = defaultdict(list)
covered = None            # logs cut off by logrotate (oldest rotation present) only reach back to here
for log, names in A.site_map().items():
    recs = list(read_all(log, start, end))
    last_rot = sorted(glob.glob(glob.escape(os.path.join(A.LOGDIR, log)) + '.*.gz'),
                      key=lambda p: int(p.rsplit('.', 2)[1]))[-1:]   # oldest rotation still on disk
    if recs and last_rot and len(glob.glob(glob.escape(os.path.join(A.LOGDIR, log)) + '.*')) >= 14 \
            and datetime.fromtimestamp(os.path.getmtime(last_rot[0])).astimezone() > start:
        t0 = min(r[1] for r in recs)
        covered = t0 if covered is None or t0 > covered else covered
    if not recs:
        continue
    if recs[0][0] and '.' in recs[0][0]:          # log carries the host name: split per host
        for rec in recs:
            groups[rec[0].split(':')[0].lower()].append(rec)
    else:
        label = names[0] if len(names) == 1 else f'{names[0]} (+{len(names)-1})'
        groups[label].extend(recs)

out, every_ip = [], set()
for name, recs in groups.items():
    by_ip, ua = defaultdict(list), {}
    for vh, t, ip, path, st, u in recs:
        by_ip[ip].append((t, path, st)); ua.setdefault(ip, u)
    cls = defaultdict(int)
    for ip, h in by_ip.items():
        h.sort(); cls[A.classify(ip, h, ua[ip])] += 1
    every_ip.update(by_ip)
    ts = [r[1] for r in recs]
    out.append({'site': name, 'ips': len(by_ip), 'req': len(recs), 'human': cls['human'], 'bot': cls['bot'],
                'own': cls['own'], 'intern': cls['intern'], 'first': min(ts).isoformat(), 'last': max(ts).isoformat()})
print(json.dumps({'sites': out, 'distinct_total': len(every_ip),
                  'covered': covered.isoformat() if covered else None}))
'''


def main():
    ap = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    g = ap.add_mutually_exclusive_group()
    g.add_argument('--hours', type=int, help='last N hours')
    g.add_argument('--days', type=int, help='last N days (default 30)')
    g.add_argument('--day', help='one calendar day, YYYY-MM-DD')
    ap.add_argument('--sort', choices=('human', 'ips', 'req', 'name'), default='human')
    ap.add_argument('--csv', action='store_true')
    ap.add_argument('--all', action='store_true', help='also list subdomains without human visitors')
    a = ap.parse_args()

    from datetime import datetime, timedelta
    now = datetime.now().astimezone()
    if a.day:
        start = datetime.fromisoformat(a.day).astimezone()
        end, span = start + timedelta(days=1), a.day
    else:
        days = a.days if a.days or a.hours else 30
        h = days * 24 if days else a.hours
        start, end, span = now - timedelta(hours=h), now, (f'letzte {days} Tage' if days else f'letzte {h} h')

    r = subprocess.run(['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10', '-l', 'gh', HOST,
                        'nice python3 - ' + start.isoformat() + ' ' + end.isoformat()],
                       input=REMOTE, capture_output=True, text=True, timeout=300)
    if r.returncode != 0:
        sys.exit(f'heissa: {r.stderr.strip()}')
    data = json.loads(r.stdout)
    rows = data['sites']
    key = {'human': lambda x: (-x['human'], -x['ips']), 'ips': lambda x: (-x['ips'], x['site']),
           'req': lambda x: (-x['req'], x['site']), 'name': lambda x: x['site']}[a.sort]
    rows.sort(key=key)
    hidden = [] if a.all else [x for x in rows if x['human'] == 0]
    rows = [x for x in rows if x not in hidden]

    if a.csv:
        print('site;ips;human;bot;own;intern;req;first;last')
        for x in rows:
            print(';'.join(str(x[k]) for k in ('site', 'ips', 'human', 'bot', 'own', 'intern', 'req', 'first', 'last')))
        return

    print(f'Verschiedene IPs je Subdomain – heissa, {span} ({start:%d.%m. %H:%M} – {end:%d.%m. %H:%M})')
    print('Mensch = Browser, lädt CSS/JS/Bilder, keine Angriffspfade (wie der Tagesbericht 06:00).')
    if data.get('covered') and datetime.fromisoformat(data['covered']) > start + timedelta(days=1):
        print(f'Hinweis: aktive Logs reichen teils erst ab {datetime.fromisoformat(data["covered"]).astimezone():%d.%m. %H:%M} '
              f'zurück (logrotate auf heissa seit 07.12.2026: 35 Rotationen, davor 14).')
    print()
    hdr = f'{"Subdomain":40s} {"IPs":>6s} {"Mensch":>6s} {"Bot":>6s} {"eigen":>5s} {"int":>4s} {"Req":>8s}  {"erster":>11s}  {"letzter":>11s}'
    print(hdr)
    print('-' * len(hdr))
    tot = {k: 0 for k in ('ips', 'human', 'bot', 'own', 'intern', 'req')}
    for x in rows:
        f = datetime.fromisoformat(x['first']).astimezone()
        l = datetime.fromisoformat(x['last']).astimezone()
        print(f'{x["site"][:40]:40s} {x["ips"]:6d} {x["human"]:6d} {x["bot"]:6d} {x["own"]:5d} {x["intern"]:4d} '
              f'{x["req"]:8d}  {f:%d.%m. %H:%M}  {l:%d.%m. %H:%M}')
        for k in tot:
            tot[k] += x[k]
    print('-' * len(hdr))
    print(f'{"Summe (je Subdomain addiert)":40s} {tot["ips"]:6d} {tot["human"]:6d} {tot["bot"]:6d} {tot["own"]:5d} '
          f'{tot["intern"]:4d} {tot["req"]:8d}')
    print(f'{"verschiedene IPs insgesamt (alle Subd.)":40s} {data["distinct_total"]:6d}')
    print(f'\n{len(rows)} Subdomains mit Zugriffen' + (f', {len(hidden)} ohne Menschen ausgeblendet (--all zeigt sie)'
                                                      if hidden else ''))


if __name__ == '__main__':
    main()
