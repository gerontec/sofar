<?php
// heissa.de/netzextrem.php (2026-12-07): most extreme grid value of the day in DE/AT/CH with traffic light and
// region, own Sofar system in Lenggries as comparison, table of all regions. Data: /var/lib/ortsnetz-extrem/
// heute.json, written hourly by /opt/ortsnetz-extrem/ortsnetz_extrem.py from ortsnetz-auslastung.de.
date_default_timezone_set('Europe/Berlin');
$year = date('Y');
function h($s): string { return htmlspecialchars((string) $s, ENT_QUOTES, 'UTF-8'); }

$d = @json_decode((string) @file_get_contents('/var/lib/ortsnetz-extrem/heute.json'), true);
$ok = is_array($d) && !empty($d['extreme']);
$fresh = $ok && ($d['day'] ?? '') === date('Y-m-d') && time() - strtotime($d['computed']) < 3 * 3600;

function zahl(?array $v): string {
    return $v ? number_format($v['value'], $v['digits'], ',', '.') . ' ' . $v['unit'] : '–';
}
function uhr(?array $v): string { return $v ? date('H:i', strtotime($v['at'])) : ''; }
function ampel(?array $v): string {
    if (!$v) return '';
    $txt = ['gruen' => 'grün', 'gelb' => 'gelb', 'rot' => 'rot'][$v['level']] ?? $v['level'];
    return '<span class="ampel ampel-' . h($v['level']) . '" title="Ampel ' . h($txt) . '" aria-label="Ampel ' . h($txt) . '">●</span>';
}
function zelle(?array $v): string {
    return $v ? ampel($v) . ' ' . h(zahl($v)) . ' <span class="text-body-secondary small">' . h(uhr($v)) . '</span>' : '–';
}
$lim = $d['limits'] ?? null;
?><!doctype html>
<html lang="de">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Netz-Extremwerte heute – heissa.de</title>
<meta name="description" content="Extremster Wert des Tages im Stromnetz (Frequenz, Spannung) in Deutschland, Österreich und der Schweiz, mit Region und Ampel.">
<link rel="icon" href="/favicon.ico">
<script>
  document.documentElement.setAttribute('data-bs-theme',
    matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light');
</script>
<link href="/assets/bootstrap.min.css" rel="stylesheet">
<style>
  body { font-size: 1.05rem; }
  main { max-width: 64rem; }
  .ampel { font-size: 1.15em; line-height: 1; }
  .ampel-gruen { color: #198754; } .ampel-gelb { color: #e0a800; } .ampel-rot { color: #dc3545; }
  .gross .ampel { font-size: 2.2rem; vertical-align: -.15em; }
  .gross .wert { font-size: 2.2rem; font-weight: 700; }
  td, th { white-space: nowrap; }
</style>
</head>
<body>
<nav class="navbar bg-body-tertiary border-bottom">
  <div class="container">
    <a class="navbar-brand fw-semibold" href="/">heissa.de</a>
    <a class="nav-link" href="/sitemap.php">Sitemap</a>
  </div>
</nav>

<main class="container py-4">
  <h1 class="h3">Netz-Extremwerte heute</h1>
  <p class="text-body-secondary">Deutschland, Österreich, Schweiz · <?= h(date('d.m.Y')) ?>
    <?php if ($ok): ?>· Stand <?= h(date('H:i', strtotime($d['computed']))) ?> Uhr<?php endif; ?></p>

<?php if (!$ok): ?>
  <div class="alert alert-secondary">Noch keine Daten für heute. Die Werte werden stündlich berechnet.</div>
<?php else: $e = $d['extreme']; $own = $d['own'] ?? null; ?>
  <?php if (!$fresh): ?>
  <div class="alert alert-warning">Die Daten sind nicht aktuell (Stand <?= h(date('d.m. H:i', strtotime($d['computed']))) ?>).</div>
  <?php endif; ?>

  <section class="card mb-4"><div class="card-body gross">
    <h2 class="h6 text-body-secondary mb-2">Extremster Wert des Tages</h2>
    <div><?= ampel($e) ?> <span class="wert"><?= h(zahl($e)) ?></span> <span class="fs-5"><?= h($e['kind']) ?></span></div>
    <div class="fs-5 mt-1"><?= h($e['region']) ?> (<?= h($e['country']) ?>) · <?= h(uhr($e)) ?> Uhr</div>
    <div class="small text-body-secondary mt-1">Mittel über <?= (int) $e['sites'] ?> Messpunkte in 5 Minuten.
      Einzelne Geräte und kurze Spitzen lagen weiter draußen.</div>
  </div></section>

  <section class="card mb-4"><div class="card-body">
    <h2 class="h6 text-body-secondary mb-2">Vergleich: <?= h($own['label'] ?? '83661') ?></h2>
    <?php if ($own && $own['match']): $m = $own['match']; $w = $own['worst']; ?>
      <div class="fs-5"><?= ampel($m) ?> <b><?= h(zahl($m)) ?></b> <?= h($m['kind']) ?> · <?= h(uhr($m)) ?> Uhr</div>
      <?php if ($w['level'] !== 'gruen' && ($w['kind'] !== $m['kind'] || $w['value'] != $m['value'])): ?>
      <div class="mt-1">Schlechtester Wert 83661:<?= ampel($w) ?> <b><?= h(zahl($w)) ?></b> <?= h($w['kind']) ?> · <?= h(uhr($w)) ?> Uhr</div>
      <?php endif; ?>
      <div class="small text-body-secondary mt-1">Einzelmessungen des Wechselrichters (<?= (int) $own['readings'] ?> Werte seit Mitternacht), keine 5-Minuten-Mittel.</div>
    <?php else: ?>
      <div class="text-body-secondary">Heute keine Messwerte der eigenen Anlage.</div>
    <?php endif; ?>
  </div></section>

  <?php if (!empty($d['regions'])): ?>
  <section class="mb-4">
    <h2 class="h5">Alle Regionen</h2>
    <p class="small text-body-secondary">Sortiert nach Abweichung vom Normalwert. Nur Regionen mit mindestens <?= (int) $d['min_sites'] ?> Messpunkten je 5-Minuten-Wert.</p>
    <div class="table-responsive">
    <table class="table table-sm align-middle">
      <thead><tr><th>Region</th><th class="text-end">Messpunkte</th><th>Frequenz min</th><th>Spannung min</th><th>Spannung max</th></tr></thead>
      <tbody>
      <?php foreach ($d['regions'] as $r): ?>
        <tr<?= ($r['region'] === $e['region'] && $r['country'] === $e['country']) ? ' class="table-active"' : '' ?>>
          <td><?= h($r['region']) ?> <span class="text-body-secondary small"><?= h($r['country']) ?></span></td>
          <td class="text-end"><?= (int) $r['sites'] ?></td>
          <td><?= zelle($r['f_min']) ?></td><td><?= zelle($r['u_min']) ?></td><td><?= zelle($r['u_max']) ?></td>
        </tr>
      <?php endforeach; ?>
      </tbody>
    </table>
    </div>
  </section>
  <?php endif; ?>

  <section class="small text-body-secondary">
    <h2 class="h6">Ampel</h2>
    <?php if ($lim): $v = $lim['voltage']; $f = $lim['frequency_hz']; ?>
    <ul>
      <li>Spannung: <span class="ampel ampel-gruen">●</span> <?= (int) $v['warningLow'] ?>–<?= (int) $v['warningHigh'] ?> V,
        <span class="ampel ampel-gelb">●</span> außerhalb, <span class="ampel ampel-rot">●</span> ab <?= (int) $v['criticalLow'] ?> bzw. <?= (int) $v['criticalHigh'] ?> V
        (Grenzen von ortsnetz-auslastung.de).</li>
      <li>Frequenz: <span class="ampel ampel-gruen">●</span> unter ±<?= h(str_replace('.', ',', $f['yellow'])) ?> Hz,
        <span class="ampel ampel-gelb">●</span> ab ±<?= h(str_replace('.', ',', $f['yellow'])) ?> Hz,
        <span class="ampel ampel-rot">●</span> ab ±<?= h(str_replace('.', ',', $f['red'])) ?> Hz (Primärregelleistung voll im Einsatz).</li>
    </ul>
    <?php endif; ?>
    <p>Spannungswerte: Mittel sowie mittleres Minimum und Maximum der meldenden Standorte. Die Frequenz ist im
      europäischen Verbundnetz überall nahezu gleich; Unterschiede zwischen Regionen kommen von Messung und Mittelung.</p>
    <p>Daten: <a href="https://www.ortsnetz-auslastung.de/statistics" rel="noopener">ortsnetz-auslastung.de/statistics</a>
      (stündlich abgefragt)</p>
  </section>
<?php endif; ?>
</main>

<footer class="border-top py-3 small text-body-secondary">
  <div class="container">© <?= h($year) ?> heissa.de · <a href="/sitemap.php">Sitemap</a></div>
</footer>
</body>
</html>
