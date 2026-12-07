#!/usr/bin/env python3
"""Second sitemap patch (2026-12-07): the entry links to our own page heissa.de/netzextrem.php instead of the
data source. Renames the key 'ortsnetz-auslastung.de/statistics' everywhere in sitemap.php.
Run on heissa: python3 - < patch_sitemap_link.py  (writes /tmp/sitemap.php.new)."""
SRC, DST = '/home/www/sitemap.php', '/tmp/sitemap.php.new'
s = open(SRC, encoding='utf-8').read()
old_key, new_key = 'ortsnetz-auslastung.de/statistics', 'heissa.de/netzextrem.php'
reps = [
    ("    '" + old_key + "' => 'Statistik zum Stromnetz – Phasenspannungen, Netzfrequenz und PV-Forecast-Ertrag (DE, AT, CH)',",
     "    '" + new_key + "' => 'Netz-Extremwerte heute – Frequenz und Spannung in DE, AT, CH (Daten: ortsnetz-auslastung.de)',"),
    ("          '" + old_key + "' => 'https://www.ortsnetz-auslastung.de/statistics'];",
     "          '" + new_key + "' => 'https://heissa.de/netzextrem.php'];"),
    ("'" + old_key + "', 'taxsoma'", "'" + new_key + "', 'taxsoma'"),
    ("$rich['" + old_key + "'] = [$html, $text];", "$rich['" + new_key + "'] = [$html, $text];"),
]
for old, new in reps:
    assert s.count(old) == 1, old
    s = s.replace(old, new)
assert old_key not in s.replace('// Live line for ortsnetz-auslastung.de', ''), 'old key left'
open(DST, 'w', encoding='utf-8').write(s)
print('ok', DST)
