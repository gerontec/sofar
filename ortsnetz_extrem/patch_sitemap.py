#!/usr/bin/env python3
"""Patch heissa:/home/www/sitemap.php: the ortsnetz-auslastung.de entry shows the day's most extreme grid value
(traffic light, region) plus the own Sofar system as comparison, read from /var/lib/ortsnetz-extrem/heute.json.
Run on heissa as: python3 - < patch_sitemap.py  (writes /tmp/sitemap.php.new; the caller copies it in place)."""
SRC, DST = '/home/www/sitemap.php', '/tmp/sitemap.php.new'
s = open(SRC, encoding='utf-8').read()

PHP = r'''
// Live line for ortsnetz-auslastung.de (2026-12-07): most extreme grid value of the day with traffic light and
// region, own Sofar system as comparison. Written hourly by /opt/ortsnetz-extrem/ortsnetz_extrem.py; used only
// if it is from today and at most 3 h old, otherwise the static title above stays.
date_default_timezone_set('Europe/Berlin');   // PHP on heissa defaults to UTC; times and "today" are local
$rich = [];   // sub => [html, plain text for the title attribute]
$oe = @json_decode((string) @file_get_contents('/var/lib/ortsnetz-extrem/heute.json'), true);
if (is_array($oe) && !empty($oe['extreme']) && ($oe['day'] ?? '') === date('Y-m-d')
        && time() - strtotime($oe['computed']) < 3 * 3600) {
    $zahl = fn(array $v) => number_format($v['value'], $v['digits'], ',', '.') . ' ' . $v['unit'];
    $uhr  = fn(array $v) => date('H:i', strtotime($v['at']));
    $ampel = fn(array $v) => '<span class="ampel ampel-' . h($v['level']) . '" title="' . h($v['level']) . '">●</span>';
    $e = $oe['extreme'];
    $html = $ampel($e) . ' <b>' . h($zahl($e)) . '</b> ' . h($e['kind']) . ' · ' . h($e['region']) . ' (' . h($e['country'])
          . ') · ' . h($uhr($e));
    $text = 'Extremster Tageswert: ' . $zahl($e) . ' ' . $e['kind'] . ', ' . $e['region'] . ' (' . $e['country'] . '), '
          . $uhr($e) . ' Uhr, ' . $e['sites'] . ' Messpunkte (5-Minuten-Mittel), Ampel ' . $e['level'];
    $own = $oe['own'] ?? null;
    if ($own && !empty($own['match'])) {
        $m = $own['match'];
        $html .= ' &nbsp;|&nbsp; eigene: ' . $ampel($m) . ' ' . h($zahl($m)) . ' · ' . h($uhr($m));
        $text .= ' | ' . $own['label'] . ': ' . $zahl($m) . ' ' . $m['kind'] . ', ' . $uhr($m) . ' Uhr, Ampel ' . $m['level'];
        $w = $own['worst'];
        if ($w['level'] !== 'gruen' && ($w['kind'] !== $m['kind'] || $w['value'] != $m['value'])) {
            $html .= ', ' . $ampel($w) . ' ' . h($zahl($w)) . ' ' . h($w['kind']) . ' · ' . h($uhr($w));
            $text .= '; schlechtester eigener Wert ' . $zahl($w) . ' ' . $w['kind'] . ', ' . $uhr($w) . ' Uhr, Ampel ' . $w['level'];
        }
    }
    $text .= ' | Stand ' . date('H:i', strtotime($oe['computed']));
    $rich['ortsnetz-auslastung.de/statistics'] = [$html, $text];
}
'''

reps = [
    ("function h(string $s): string { return htmlspecialchars($s, ENT_QUOTES, 'UTF-8'); }\n",
     "function h(string $s): string { return htmlspecialchars($s, ENT_QUOTES, 'UTF-8'); }\n" + PHP),
    ("  .liste .host { font-family: var(--bs-font-monospace); }\n",
     "  .liste .host { font-family: var(--bs-font-monospace); }\n"
     "  .ampel { font-size: 1.1em; line-height: 1; }\n"
     "  .ampel-gruen { color: #198754; } .ampel-gelb { color: #e0a800; } .ampel-rot { color: #dc3545; }\n"),
    ('<li title="<?= h($host . \' – \' . $title) ?>"><a class="host" href="<?= h($href) ?>"><?= h($host) ?></a> – <?= h($title) ?></li>',
     '<li title="<?= h($host . \' – \' . (isset($rich[$sub]) ? $rich[$sub][1] : $title)) ?>"><a class="host" href="<?= h($href) ?>"><?= h($host) ?></a> – '
     '<?= isset($rich[$sub]) ? $rich[$sub][0] : h($title) ?></li>'),
]
for old, new in reps:
    assert s.count(old) == 1, old
    s = s.replace(old, new)
open(DST, 'w', encoding='utf-8').write(s)
print('ok', DST)
