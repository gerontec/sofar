#!/usr/bin/env python3
"""Fetch the newest ERiC release from the ELSTER developer area (cron job, runs on the dell).

Logs in to https://www.elster.de/elsterweb/entwickler/login (plain username/password form
with CSRF token, no captcha), scans the developer pages for ERiC download links, and if a
version newer than everything in DEST exists, downloads it, unpacks it, records the version
in the taxsoma repo (commit + push) and sends a mail.

Only the version marker goes to git: the ERiC files themselves must not be redistributed on
their own (ELSTER licence), so they stay out of the public repo.

Activating a new version (symlink ~/eric on the notebook, ERiC subset on heissa) stays a
manual step: a new ERiC may change CryptParams/DruckParams versions and must be tested first.

Credentials (first match wins):
  $ELSTER_DEV_USER / $ELSTER_DEV_PASS
  ~/.config/eric_update/credentials   line 1 = username, line 2 = password (chmod 600)

Environment:
  ERIC_UPDATE_MAIL_TO   mail recipient (no mail when unset)
  ERIC_UPDATE_DEST      download dir (default /mnt/archive/eric)
  ERIC_UPDATE_REPO      taxsoma clone for the version marker (default ~/taxsoma)
  ERIC_UPDATE_BRANCH    branch to push (default elster-api)

Usage:
  eric_update.py            # check, download + unpack + git push + mail if newer
  eric_update.py --list     # only print the versions found on the portal
  eric_update.py --no-git   # skip commit/push
"""
import argparse
import json
import os
import re
import subprocess
import sys
import time
import zipfile
from email.mime.text import MIMEText
from email.utils import formatdate
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urljoin, urlparse

import requests

BASE = 'https://www.elster.de'
LOGIN_URL = BASE + '/elsterweb/entwickler/login'
START_PAGES = [
    '/elsterweb/entwickler/infoseite/eric',
    '/elsterweb/entwickler/infoseite/ressourcen',
]
ALLOWED_HOSTS = {'www.elster.de', 'download.elster.de'}
UA = 'Mozilla/5.0 (X11; Linux x86_64; rv:140.0) Gecko/20100101 Firefox/140.0'
PLATFORM = os.environ.get('ERIC_PLATFORM', 'Linux-x86_64')
# e.g. ERiC-44.3.6.0-Linux-x86_64.jar
FILE_RE = re.compile(r'ERiC-(\d+(?:\.\d+){2,3})-([A-Za-z0-9_\-]+?)\.(jar|zip)', re.I)
DIR_RE = re.compile(r'ERiC-(\d+(?:\.\d+){2,3})')
MAX_PAGES = 25
MARKER = 'elster_api/ERIC_VERSION'


def log(msg):
    print(time.strftime('%Y-%m-%d %H:%M:%S'), msg, flush=True)


def vkey(v):
    return tuple(int(x) for x in v.split('.'))


class Page(HTMLParser):
    def __init__(self):
        super().__init__()
        self.links, self.csrf = [], None

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if tag == 'a' and a.get('href'):
            self.links.append(a['href'])
        if tag == 'input' and a.get('name') == '_csrf' and self.csrf is None:
            self.csrf = a.get('value')


def parse(html):
    p = Page()
    p.feed(html)
    return p


def credentials():
    u, p = os.environ.get('ELSTER_DEV_USER'), os.environ.get('ELSTER_DEV_PASS')
    if u and p:
        return u, p
    f = Path.home() / '.config/eric_update/credentials'
    if f.exists():
        lines = f.read_text().splitlines()
        if len(lines) >= 2:
            return lines[0].strip(), lines[1].strip()
    sys.exit('no credentials: set ELSTER_DEV_USER/ELSTER_DEV_PASS or ~/.config/eric_update/credentials')


def login(s):
    r = s.get(LOGIN_URL, timeout=30)
    r.raise_for_status()
    csrf = parse(r.text).csrf
    if not csrf:
        sys.exit('login page: no _csrf token found (page layout changed?)')
    user, pw = credentials()
    r = s.post(LOGIN_URL, timeout=30, data={
        'username': user, 'password': pw, '_csrf': csrf, 'entwicklerLogin': ''})
    r.raise_for_status()
    if 'entwicklerLoginForm' in r.text:
        sys.exit('login failed (login form shown again) - check username/password')
    log(f'login ok ({r.url})')


def find_releases(s):
    """Crawl the developer area (bounded) and collect ERiC download links."""
    seen, queue, found = set(), [urljoin(BASE, p) for p in START_PAGES], {}
    while queue and len(seen) < MAX_PAGES:
        url = queue.pop(0)
        if url in seen:
            continue
        seen.add(url)
        r = s.get(url, timeout=30)
        if r.status_code != 200 or 'html' not in r.headers.get('content-type', ''):
            continue
        if 'entwicklerLoginForm' in r.text:
            sys.exit(f'session lost: {url} shows the login form again')
        for href in parse(r.text).links:
            full = urljoin(url, href).split('#')[0]
            pu = urlparse(full)
            if pu.hostname not in ALLOWED_HOSTS:
                continue
            m = FILE_RE.search(full)
            if m:
                found.setdefault((m.group(1), m.group(2)), full)
            elif pu.hostname == 'www.elster.de' and pu.path.startswith('/elsterweb/entwickler/') \
                    and re.search(r'eric|download|ressourc|version', pu.path, re.I) \
                    and 'logout' not in pu.path:
                queue.append(full)
    log(f'{len(seen)} pages scanned, {len(found)} ERiC files found')
    return found


def local_newest(dest):
    vs = [m.group(1) for p in dest.iterdir() if (m := DIR_RE.match(p.name))]
    return max(vs, key=vkey) if vs else None


def download(s, url, target):
    tmp = target.with_name(target.name + '.part')
    with s.get(url, stream=True, timeout=120) as r:
        r.raise_for_status()
        if 'html' in r.headers.get('content-type', ''):
            sys.exit(f'download returned HTML instead of a file: {url}')
        with open(tmp, 'wb') as fh:
            for chunk in r.iter_content(1 << 20):
                fh.write(chunk)
    if not zipfile.is_zipfile(tmp):
        tmp.unlink()
        sys.exit(f'downloaded file is not a jar/zip: {url}')
    tmp.rename(target)
    log(f'downloaded {target} ({target.stat().st_size / 1e6:.1f} MB)')


def unpack(jar, dest):
    out = dest / jar.stem  # ERiC-x.y.z.w-Linux-x86_64
    with zipfile.ZipFile(jar) as z:
        for n in z.namelist():
            if n.startswith('/') or '..' in Path(n).parts:
                sys.exit(f'unsafe path in archive: {n}')
        z.extractall(out)
    for p in out.rglob('*'):  # zipfile drops the exec bit
        if p.is_file() and (p.suffix == '.so' or '.so.' in p.name or p.parent.name == 'bin'):
            p.chmod(p.stat().st_mode | 0o755)
    log(f'unpacked to {out}')
    return out


def git(repo, *args):
    return subprocess.run(['git', '-C', str(repo), *args], check=True, timeout=120,
                          capture_output=True, text=True).stdout.strip()


def push_marker(version, have):
    repo = Path(os.environ.get('ERIC_UPDATE_REPO', Path.home() / 'taxsoma'))
    branch = os.environ.get('ERIC_UPDATE_BRANCH', 'elster-api')
    if not (repo / '.git').exists():
        log(f'git: no clone at {repo}, skipped')
        return None
    git(repo, 'checkout', '-q', branch)
    git(repo, 'pull', '-q', '--rebase', 'origin', branch)
    (repo / MARKER).write_text(version + '\n')
    git(repo, 'add', MARKER)
    if not git(repo, 'status', '--porcelain', MARKER):
        log('git: marker already up to date')
        return None
    git(repo, 'commit', '-q', '-m', f'ERiC {version} available (was {have})\n\n'
        'Recorded by eric_update.py; ERiC itself stays out of the repo (ELSTER licence).')
    git(repo, 'push', '-q', 'origin', branch)
    sha = git(repo, 'rev-parse', '--short', 'HEAD')
    log(f'git: pushed {sha} to {branch}')
    return sha


def mail(to, subject, body):
    msg = MIMEText(body, 'plain', 'utf-8')
    msg['Subject'], msg['To'], msg['From'] = subject, to, 'eric_update@dell-3660'
    msg['Date'] = formatdate(localtime=True)
    subprocess.run(['/usr/sbin/sendmail', '-t', '-oi'], input=msg.as_bytes(), check=True, timeout=60)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--dest', default=os.environ.get('ERIC_UPDATE_DEST', '/mnt/archive/eric'))
    ap.add_argument('--list', action='store_true', help='only list the versions found')
    ap.add_argument('--no-git', action='store_true', help='skip commit/push of the version marker')
    a = ap.parse_args()

    dest = Path(a.dest)
    dest.mkdir(parents=True, exist_ok=True)
    s = requests.Session()
    s.headers['User-Agent'] = UA
    login(s)
    found = find_releases(s)
    if a.list:
        for (v, plat), url in sorted(found.items(), key=lambda kv: vkey(kv[0][0])):
            print(f'{v:12} {plat:20} {url}')
        return
    mine = {v: url for (v, plat), url in found.items() if plat.lower() == PLATFORM.lower()}
    if not mine:
        sys.exit(f'no {PLATFORM} download found - page layout changed? run with --list')
    newest = max(mine, key=vkey)
    have = local_newest(dest)
    log(f'portal newest {newest}, local newest {have}')
    if have and vkey(newest) <= vkey(have):
        return
    jar = dest / f'ERiC-{newest}-{PLATFORM}.jar'
    download(s, mine[newest], jar)
    out = unpack(jar, dest)
    (dest / 'latest.json').write_text(json.dumps(
        {'version': newest, 'jar': str(jar), 'dir': str(out), 'url': mine[newest],
         'fetched': time.strftime('%Y-%m-%d %H:%M:%S')}, indent=2) + '\n')
    sha = None if a.no_git else push_marker(newest, have)
    to = os.environ.get('ERIC_UPDATE_MAIL_TO')
    if to:
        mail(to, f'ERiC {newest} heruntergeladen',
             f'Neue ERiC-Version {newest} (bisher {have}).\n\nJar: {jar}\nEntpackt: {out}\n'
             f'taxsoma {MARKER}: {sha or "nicht gepusht"}\n\n'
             'Noch nicht aktiviert: Changelog lesen, CryptParams/DruckParams gegen ericdef.h prüfen,\n'
             'dann ~/eric auf dem Notebook umhängen und den ERiC-Teil auf heissa (taxsoma) erneuern.\n')
        log(f'mail sent to {to}')


if __name__ == '__main__':
    main()
