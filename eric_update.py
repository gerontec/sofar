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
  ERIC_PLATFORMS        comma list (default Linux-x86_64,Windows-x86_64; also Darwin-universal)

Licence: ELSTER shows the ERiC licence contract before each major version's download page.
Accepting it is a declaration for the manufacturer; the user allowed this job to accept it
automatically (2026-12-03). The contract page is archived in <dest>/licences before accepting.

Usage:
  eric_update.py --accept-licence   # check, accept the licence if asked, download + unpack + git push + mail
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
PLATFORMS = [x.strip() for x in os.environ.get('ERIC_PLATFORMS', 'Linux-x86_64,Windows-x86_64').split(',') if x.strip()]
# e.g. ERiC-44.3.6.0-Linux-x86_64.jar
FILE_RE = re.compile(r'ERiC-(\d+(?:\.\d+){2,3})-([A-Za-z0-9_\-]+?)\.jar$', re.I)
MAX_PAGES = 25
MARKER = 'elster_api/ERIC_VERSION'
DEST = Path('/mnt/archive/eric')
ACCEPTED, PENDING = [], []  # licence pages accepted / skipped in this run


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


def find_releases(s, accept=False):
    """Crawl the developer area (bounded) and collect ERiC download links."""
    seen, queue, found, majors = set(), [urljoin(BASE, p) for p in START_PAGES], {}, {}
    while (queue or majors) and len(seen) < MAX_PAGES:
        if not queue:
            queue.append(majors.pop(max(majors)))
            majors.clear()
        url = queue.pop(0)
        if url in seen:
            continue
        seen.add(url)
        r = s.get(url, timeout=30)
        if r.status_code != 200 or 'html' not in r.headers.get('content-type', ''):
            continue
        if '/lizenzvertrag/' in r.url:
            r = accept_licence(s, r, accept)
            if r is None:
                continue
        if 'entwicklerLoginForm' in r.text:
            sys.exit(f'session lost: {url} shows the login form again')
        for href in parse(r.text).links:
            full = urljoin(url, href).split('#')[0]
            pu = urlparse(full)
            if pu.hostname not in ALLOWED_HOSTS:
                continue
            m = FILE_RE.search(pu.path)
            if m:
                found.setdefault((m.group(1), m.group(2)), full)
            elif (dm := re.search(r'/download_eric_(\d+)$', pu.path)):
                majors[int(dm.group(1))] = full  # only the newest major is opened below
            elif pu.hostname == 'www.elster.de' and pu.path.startswith('/elsterweb/entwickler/') \
                    and re.search(r'eric|download|ressourc|version', pu.path, re.I) \
                    and 'logout' not in pu.path:
                queue.append(full)
    log(f'{len(seen)} pages scanned, {len(found)} ERiC files found')
    return found


def accept_licence(s, r, accept):
    """ELSTER shows the ERiC licence contract before every major version's download page.
    Accepting is a declaration for the manufacturer; the user allowed it on 2026-12-03 for this
    job (--accept-licence). The contract text is archived in <dest>/licences before accepting."""
    name = r.url.rstrip('/').rsplit('/', 1)[-1]
    if not accept:
        PENDING.append(name)
        log(f'licence {name} not accepted (run with --accept-licence): download page skipped')
        return None
    d = DEST / 'licences'
    d.mkdir(parents=True, exist_ok=True)
    f = d / f'{name}_{time.strftime("%Y%m%d_%H%M%S")}.html'
    f.write_text(r.text, encoding='utf-8')
    csrf = parse(r.text).csrf
    if not csrf:
        sys.exit(f'licence page {name}: no _csrf token')
    r2 = s.post(r.url, data={'_csrf': csrf}, timeout=30)
    r2.raise_for_status()
    if '/lizenzvertrag/' in r2.url:
        sys.exit(f'licence {name}: still on the contract page after accepting')
    log(f'licence {name} accepted, contract saved to {f}')
    ACCEPTED.append(name)
    return r2


def local_has(dest, version, platform):
    return (dest / f'ERiC-{version}-{platform}.jar').exists()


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
    global DEST
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--dest', default=os.environ.get('ERIC_UPDATE_DEST', '/mnt/archive/eric'))
    ap.add_argument('--list', action='store_true', help='only list the versions found')
    ap.add_argument('--no-git', action='store_true', help='skip commit/push of the version marker')
    ap.add_argument('--accept-licence', action='store_true',
                    help='accept the ERiC licence contract when ELSTER asks (contract text is archived)')
    a = ap.parse_args()

    DEST = dest = Path(a.dest)
    dest.mkdir(parents=True, exist_ok=True)
    s = requests.Session()
    s.headers['User-Agent'] = UA
    login(s)
    found = find_releases(s, a.accept_licence)
    if a.list:
        for (v, plat), url in sorted(found.items(), key=lambda kv: (vkey(kv[0][0]), kv[0][1])):
            print(f'{v:12} {plat:20} {url}')
        return
    state_file = dest / 'latest.json'
    state = json.loads(state_file.read_text()) if state_file.exists() else {}
    have = state.get('version')
    new_files = []
    newest_all = None
    for plat in PLATFORMS:
        mine = {v: url for (v, p), url in found.items() if p.lower() == plat.lower()}
        if not mine:
            log(f'no {plat} download found - page layout changed? run with --list')
            continue
        newest = max(mine, key=vkey)
        newest_all = newest if not newest_all or vkey(newest) > vkey(newest_all) else newest_all
        if local_has(dest, newest, plat):
            continue
        jar = dest / f'ERiC-{newest}-{plat}.jar'
        download(s, mine[newest], jar)
        out = unpack(jar, dest)
        new_files.append((plat, newest, jar, out))
        state.setdefault('platforms', {})[plat] = {'version': newest, 'jar': str(jar), 'dir': str(out),
                                                   'url': mine[newest]}
    log(f'portal newest {newest_all}, previous {have}, downloaded {len(new_files)}')
    if not new_files and not ACCEPTED and not PENDING:
        return
    sha = None
    if new_files:
        state.update(version=newest_all, fetched=time.strftime('%Y-%m-%d %H:%M:%S'))
        state_file.write_text(json.dumps(state, indent=2) + '\n')
        if not a.no_git and (not have or vkey(newest_all) > vkey(have)):
            sha = push_marker(newest_all, have)
    to = os.environ.get('ERIC_UPDATE_MAIL_TO')
    if to:
        lines = [f'{p}: ERiC {v} -> {o}' for p, v, _, o in new_files]
        body = ('Neu heruntergeladen:\n' + '\n'.join(lines) + '\n\n' if lines else '') + \
            (f'Lizenzvertrag akzeptiert (Text in {dest}/licences): {", ".join(ACCEPTED)}\n' if ACCEPTED else '') + \
            (f'Lizenzvertrag wartet auf Zustimmung: {", ".join(PENDING)}\n' if PENDING else '') + \
            (f'taxsoma {MARKER}: {sha}\n' if sha else '') + \
            '\nNoch nicht aktiviert: Changelog lesen, CryptParams/DruckParams gegen ericdef.h prüfen,\n' \
            'dann ~/eric auf dem Notebook, den ERiC-Teil auf heissa und das Windows-Paket erneuern.\n'
        mail(to, f'ERiC {newest_all}: {len(new_files)} neue Downloads', body)
        log(f'mail sent to {to}')


if __name__ == '__main__':
    main()
