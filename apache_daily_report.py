#!/usr/bin/env python3
"""Daily Apache report for heissa: distinct IPs per site and visit duration, sent by mail.

Runs on heissa (user gh is in group adm and can read /var/log/apache2).
Sites are taken from /etc/apache2/sites-enabled/*.conf (CustomLog path -> ServerName).

Classification per IP and site:
  own     - own connection (OWN_NETS), shown separately
  intern  - private / docker / VPN addresses
  human   - browser user agent, loads assets (css/js/images), no attack probes
  bot     - everything else (crawlers, scanners, link previews, API clients)
Visit = requests of one IP on one site without a gap > 30 min; duration = last - first request.

Usage:
  apache_daily_report.py                 # yesterday, print only
  apache_daily_report.py --mail          # yesterday, send mail to $REPORT_MAIL_TO
  apache_daily_report.py --hours 48      # last 48 h up to now
"""
import argparse, glob, gzip, ipaddress, os, re, statistics, subprocess, sys
from collections import defaultdict, Counter
from datetime import datetime, timedelta
from email.mime.text import MIMEText
from email.utils import formatdate

LOGDIR = '/var/log/apache2'
SITES = '/etc/apache2/sites-enabled'
OWN_NETS = [ipaddress.ip_network(n) for n in ('178.25.117.246/32', '2a02:810d:4117:7300::/64')]
INTERNAL_NETS = [ipaddress.ip_network(n) for n in
                 ('10.0.0.0/8', '172.16.0.0/12', '192.168.0.0/16', '127.0.0.0/8', '::1/128', 'fc00::/7')]
GAP = timedelta(minutes=30)

# combined, optionally prefixed by a vhost field ("%V " or "%v:%p ")
RX = re.compile(r'^(?:(\S+) )?(\S+) \S+ \S+ \[([^\]]+)\] "(?:(\S+) (\S+)[^"]*|[^"]*)" (\d{3}) \S+'
                r'(?: "([^"]*)" "([^"]*)")?')
BOT_UA = re.compile(r'bot|crawl|spider|slurp|facebookexternalhit|curl|wget|python|go-http|axios|'
                    r'thethingsstack|scan|zgrab|masscan|nuclei|httpclient|okhttp|java/|libwww|'
                    r'headless|feedfetcher|preview|monitor|uptime|censys|expanse|palo alto|'
                    r'rootevidence|http://|https://', re.I)
PROBE = re.compile(r'\.env|\.git|wp-|wordpress|phpmyadmin|\.sql|\.zip|\.bak|_history|/owa/|'
                   r'/cgi-bin|/vendor/|xmlrpc|/admin|\.aws|config\.(php|json|yml)', re.I)
STATIC = re.compile(r'\.(css|js|png|jpe?g|gif|svg|ico|webp|avif|webm|mp4|woff2?|ttf|map)(\?|$)', re.I)


def site_map():
    """CustomLog file -> list of ServerNames (only *.conf files are loaded by Apache)."""
    m = defaultdict(list)
    for f in sorted(glob.glob(os.path.join(SITES, '*.conf'))):
        try:
            txt = open(f, errors='replace').read()
        except PermissionError:
            continue
        names = re.findall(r'^\s*ServerName\s+(\S+)', txt, re.M | re.I)
        for log in re.findall(r'^\s*CustomLog\s+(\S+)', txt, re.M | re.I):
            log = os.path.basename(log.replace('${APACHE_LOG_DIR}', LOGDIR))
            # several vhosts or macros in one file: label by config file name
            label = names[0] if len(set(names)) == 1 and '$' not in names[0] \
                else re.sub(r'(-le-ssl)?\.conf$', '', os.path.basename(f))
            if label not in m[log]:
                m[log].append(label)
    return m


def open_log(path):
    return gzip.open(path, 'rt', errors='replace') if path.endswith('.gz') else open(path, errors='replace')


def read_site(base, start, end):
    """Yield (vhost, t, ip, path, status, ua) from base log and its rotations covering [start, end)."""
    files = [os.path.join(LOGDIR, base), os.path.join(LOGDIR, f'{base}.1')] \
        + [os.path.join(LOGDIR, f'{base}.{i}.gz') for i in range(2, 4)]
    for p in files:
        if not os.path.exists(p):
            continue
        if datetime.fromtimestamp(os.path.getmtime(p)).astimezone() < start:
            continue  # file ends before window
        with open_log(p) as fh:
            for line in fh:
                m = RX.match(line)
                if not m:
                    continue
                vh, ip, ts, meth, path, st, ref, ua = m.groups()
                try:
                    t = datetime.strptime(ts, '%d/%b/%Y:%H:%M:%S %z')
                except ValueError:
                    continue
                if start <= t < end:
                    yield vh, t, ip, path or '', int(st), ua or '-'


def in_nets(ip, nets):
    try:
        a = ipaddress.ip_address(ip)
    except ValueError:
        return False
    return any(a in n for n in nets)


def classify(ip, hits, ua):
    if in_nets(ip, OWN_NETS):
        return 'own'
    if in_nets(ip, INTERNAL_NETS):
        return 'intern'
    if not ua or ua == '-' or BOT_UA.search(ua):
        return 'bot'
    if any(PROBE.search(p) for _, p, _ in hits):
        return 'bot'
    if all(s >= 400 for _, _, s in hits):
        return 'bot'
    if not any(STATIC.search(p) and s < 400 for _, p, s in hits):
        return 'bot'  # real browsers load css/js/images
    return 'human'


def visits(hits):
    out, cur = [], [hits[0]]
    for h in hits[1:]:
        if h[0] - cur[-1][0] > GAP:
            out.append(cur)
            cur = []
        cur.append(h)
    out.append(cur)
    return out


def fmt_s(s):
    if s < 60:
        return f'{s:.0f}s'
    if s < 3600:
        return f'{s/60:.1f}m'
    return f'{s/3600:.1f}h'


def analyse(label, records):
    by_ip = defaultdict(list)
    uas = defaultdict(Counter)
    for vh, t, ip, path, st, ua in records:
        by_ip[ip].append((t, path, st))
        uas[ip][ua] += 1
    if not by_ip:
        return None
    cls = {}
    for ip, h in by_ip.items():
        h.sort()
        cls[ip] = classify(ip, h, uas[ip].most_common(1)[0][0])
    r = {'site': label, 'req': sum(len(h) for h in by_ip.values()), 'ips': len(by_ip)}
    for k in ('human', 'bot', 'own', 'intern'):
        r[k] = sum(1 for c in cls.values() if c == k)
    hv = [v for ip, c in cls.items() if c == 'human' for v in visits(by_ip[ip])]
    dur = [(v[-1][0] - v[0][0]).total_seconds() for v in hv]
    r['visits'] = len(hv)
    r['med'] = statistics.median(dur) if dur else None
    r['mean'] = statistics.mean(dur) if dur else None
    r['gt1m'] = sum(1 for d in dur if d >= 60)
    r['max'] = max(dur) if dur else None
    pages = Counter(p.split('?')[0] for ip, c in cls.items() if c == 'human'
                    for _, p, s in by_ip[ip] if not STATIC.search(p) and s < 400)
    r['pages'] = pages.most_common(3)
    r['humans'] = sorted(((ip, len(by_ip[ip]), (by_ip[ip][-1][0] - by_ip[ip][0][0]).total_seconds(),
                           uas[ip].most_common(1)[0][0]) for ip, c in cls.items() if c == 'human'),
                         key=lambda x: -x[2])
    return r


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--hours', type=int, help='last N hours up to now instead of yesterday')
    ap.add_argument('--mail', action='store_true', help='send the report to $REPORT_MAIL_TO')
    a = ap.parse_args()

    now = datetime.now().astimezone()
    if a.hours:
        start, end = now - timedelta(hours=a.hours), now
        span = f'letzte {a.hours} h'
    else:
        end = now.replace(hour=0, minute=0, second=0, microsecond=0)
        start = end - timedelta(days=1)
        span = f'{start:%d.%m.%Y}'

    results = []
    for log, names in site_map().items():
        recs = list(read_site(log, start, end))
        if not recs:
            continue
        if recs[0][0] and '.' in recs[0][0]:  # log carries the host name: split per host
            per = defaultdict(list)
            for rec in recs:
                per[rec[0].split(':')[0].lower()].append(rec)
            for host, rr in per.items():
                r = analyse(host, rr)
                if r:
                    results.append(r)
        else:
            label = names[0] if len(names) == 1 else f'{names[0]} (+{len(names)-1})'
            r = analyse(label, recs)
            if r:
                results.append(r)
    results.sort(key=lambda r: (-r['human'], -r['ips']))

    L = [f'Apache-Bericht heissa – {span}  ({start:%d.%m. %H:%M} – {end:%d.%m. %H:%M})', '',
         'IPs = verschiedene IP-Adressen. Mensch = Browser, lädt CSS/JS/Bilder, keine Angriffspfade.',
         'Besuch = keine Pause > 30 min; Dauer = erster bis letzter Request (Einzelaufruf = 0 s).', '']
    hdr = f'{"Site":34s} {"IPs":>5s} {"Mensch":>6s} {"Bot":>5s} {"eigen":>5s} {"int":>3s} {"Req":>7s} ' \
          f'{"Besuche":>7s} {"Median":>6s} {"Mittel":>6s} {">1min":>5s} {"Max":>6s}'
    L += [hdr, '-' * len(hdr)]
    tot = Counter()
    for r in results:
        d = lambda k: fmt_s(r[k]) if r[k] is not None else '-'
        L.append(f'{r["site"][:34]:34s} {r["ips"]:5d} {r["human"]:6d} {r["bot"]:5d} {r["own"]:5d} '
                 f'{r["intern"]:3d} {r["req"]:7d} {r["visits"]:7d} {d("med"):>6s} {d("mean"):>6s} '
                 f'{r["gt1m"]:5d} {d("max"):>6s}')
        for k in ('ips', 'human', 'bot', 'own', 'intern', 'req', 'visits', 'gt1m'):
            tot[k] += r[k]
    L.append('-' * len(hdr))
    L.append(f'{"Summe (IPs je Site addiert)":34s} {tot["ips"]:5d} {tot["human"]:6d} {tot["bot"]:5d} '
             f'{tot["own"]:5d} {tot["intern"]:3d} {tot["req"]:7d} {tot["visits"]:7d} {"":>6s} {"":>6s} '
             f'{tot["gt1m"]:5d}')

    L += ['', 'Menschliche Besucher je Site (längste zuerst, max. 8):']
    for r in results:
        if not r['humans']:
            continue
        L.append(f'  {r["site"]}   Top-Seiten: ' + ', '.join(f'{p} ({n})' for p, n in r['pages']))
        for ip, n, dur, ua in r['humans'][:8]:
            L.append(f'    {ip:40s} {n:5d} Req  {fmt_s(dur):>6s}  {ua[:55]}')
    body = '\n'.join(L) + '\n'

    if not a.mail:
        sys.stdout.write(body)
        return
    to = os.environ.get('REPORT_MAIL_TO')
    if not to:
        sys.exit('REPORT_MAIL_TO is not set')
    msg = MIMEText(body, 'plain', 'utf-8')
    msg['Subject'] = f'Apache heissa {span}: {tot["human"]} Menschen-IPs, {tot["ips"]} IPs gesamt'
    msg['To'] = to
    msg['Date'] = formatdate(localtime=True)
    subprocess.run(['/usr/sbin/sendmail', '-t', '-oi'], input=msg.as_bytes(), check=True)


if __name__ == '__main__':
    main()
