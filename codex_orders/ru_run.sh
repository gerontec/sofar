#!/bin/bash
# Run one Codex order per site to add Russian (ru); sequential, one log per site.
cd /home/gh/python
order() {  # $1=name $2=path $3=extra
cat <<O
# Auftrag: Russisch (ru) als fünfte Sprache NUR für $1 ($2)

Nur diese eine Seite. Umfang ist klein genug für einen Durchgang - NICHT abbrechen, nicht auf später verschieben.

1. Server: \`ssh -l gh heissa.de\` (immer -l gh, \`scp -o User=gh\`). Dateien gehören www-data: über Temp-Datei + \`sudo install\`.
   Backup existiert schon (*.bak_20261202_ru) - NICHT überschreiben, kein neues nötig.
2. \`'ru' => 'Русский'\` in \$LANGS ergänzen; inc/lang/ru.php mit exakt denselben Schlüsseln wie inc/lang/de.php.
3. Übersetzung machst DU selbst (du bist das Sprachmodell), vollständig, Schlüssel für Schlüssel aus de.php.
   Kein externer Übersetzungsdienst. Firmen-, Personen-, Ortsnamen, Adressen, Telefon, E-Mail unverändert.
   Inline-HTML in den Werten beibehalten.
4. Sprachabhängige Stellen für ru erweitern (hreflang, Umschalter, books.heissa.de-Links → bei ru &lang=en,
   CC-Lizenz deed.ru). Vorarbeiten eines früheren Laufs evtl. unter /tmp/ru-i18n/ (nur als Hilfe, prüfen).
$3
5. Test (Skript englisch): alle Unterseiten mit ?lang=ru → 200, <html lang="ru">, keine PHP-Warnungen,
   Schlüssel de/en/fr/it/ru identisch, php -l; de/en/fr/it weiter 200.
6. Kurzer Bericht. Nichts committen, nur $2 ändern.
O
}
run() { order "$1" "$2" "$3" > codex_orders/20261202_ru_$1.md
  echo "=== $1 $(date +%T)" >> logs/codex_russisch.log
  codex exec --dangerously-bypass-approvals-and-sandbox -C /home/gh/python - < codex_orders/20261202_ru_$1.md > logs/codex_ru_$1.log 2>&1
  echo "=== $1 done $(date +%T) rc=$?" >> logs/codex_russisch.log; }
run heissa /home/www "   Leitspruch: motto_sub = „Черпать из полноты …“; motto_note klein, sinngemäß wie en/fr/it: nur im Deutschen trägt „schöpfen“ die Mehrfachbedeutung (Wasser schöpfen wie das Wasserrad, Wurzel von „Schöpfung“ = творение, „aus dem Vollen“ = aus der Fülle); Bezug Joh 1,16 Synodal: «И от полноты Его все мы приняли и благодать на благодать». Nur index.php und inc/lang/ ändern, sonst nichts in /home/www."
run oswald /var/www/oswald ""
run lijsen /var/www/lijsen "   Nur die Seitentexte (inc/lang). Impressum/Datenschutz kommen in einem eigenen Auftrag; bis dahin zeigt ru dort wie en/fr/it das deutsche Original."
run oettl /var/www/oettl ""
run schwarzenberger /var/www/schwarzenberger ""
order lijsen_recht /var/www/lijsen "   NUR Rechtstexte: Impressum und Datenschutzerklärung (impressum-original.html, datenschutz-original.html) vollständig und wörtlich ins Russische übersetzen, als impressum-ru.html / datenschutz-ru.html, und in impressum.php/datenschutz.php bei lang=ru einbinden. Abschnittsweise arbeiten (Überschrift für Überschrift), bis alles fertig ist. Nichts kürzen. Platzhalter XXX bleibt." > codex_orders/20261202_ru_lijsen_recht.md
echo "=== lijsen_recht $(date +%T)" >> logs/codex_russisch.log
codex exec --dangerously-bypass-approvals-and-sandbox -C /home/gh/python - < codex_orders/20261202_ru_lijsen_recht.md > logs/codex_ru_lijsen_recht.log 2>&1
echo "=== lijsen_recht done $(date +%T) rc=$? ALL_DONE" >> logs/codex_russisch.log
