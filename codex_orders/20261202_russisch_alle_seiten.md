# Auftrag: Russisch (ru) als fünfte Sprache auf allen mehrsprachigen heissa-Seiten

Füge auf diesen Seiten Russisch als weitere Sprache hinzu (de/en/fr/it bleiben unverändert):

| Seite | Pfad auf heissa | Sprachcode |
|---|---|---|
| heissa.de | /home/www (i18n-Code oben in index.php, Texte inc/lang/) | $LANGS in index.php |
| oswald.heissa.de | /var/www/oswald | inc/i18n.php |
| oettl.heissa.de | /var/www/oettl | inc/i18n.php |
| schwarzenberger.heissa.de | /var/www/schwarzenberger | inc/i18n.php |
| lijsen.heissa.de | /var/www/lijsen | inc/i18n.php |

Die *.bak_*-Verzeichnisse NICHT anfassen.

## Vorgehen je Seite
1. Server: `ssh -l gh heissa.de` (immer -l gh, `scp -o User=gh`, nie user@host). Dateien gehören www-data:
   über Temp-Datei + `sudo cp`/`sudo install` schreiben. Vorher Backup `<pfad>.bak_20261202_ru`
   (für /home/www nur index.php + inc/ sichern, NICHT das ganze /home/www, das ist riesig).
2. `'ru' => 'Русский'` in $LANGS ergänzen; inc/lang/ru.php mit **exakt denselben Schlüsseln** wie de.php anlegen.
3. Russische Übersetzung machst DU selbst (du bist das Sprachmodell), vollständig, auch Impressum,
   Datenschutz und alle Rechtstexte. KEINEN externen Übersetzungsdienst aufrufen, nicht wegen der
   Übersetzung abbrechen. Quelle ist immer der deutsche Text (de.php bzw. die deutschen Rechtstexte).
   Firmennamen, Personennamen, Adressen, Telefonnummern, E-Mails, Ortsnamen bleiben unverändert.
4. Alles, was sprachabhängig verzweigt (z. B. hreflang, Sprachumschalter, Links wie
   books.heissa.de/?...&lang=xx, CC-Lizenzlinks deed.xx, Datums-/Zahlenformate, Wahl von
   Rechtstexten je Sprache), für ru sinnvoll erweitern. books.heissa.de kennt nur de/en → bei ru &lang=en.
   CC-Lizenz: deed.ru existiert.
5. Sprachumschalter muss "RU · Русский" zeigen; Accept-Language ru-RU muss ru liefern.

## Besonderheit heissa.de (Leitspruch)
Der deutsche Leitspruch „Aus dem Vollen schöpfen …“ bleibt auf allen Seiten oben stehen. Für ru:
- motto_sub: „Черпать из полноты …“ (черпать = Wasser schöpfen, Bezug zum Wasserrad; полнота = Fülle, Joh 1,16)
- motto_note in kleiner Schrift, sinngemäß wie en/fr/it: nur im Deutschen hat „schöpfen“ diese
  Mehrfachbedeutung (Wasser schöpfen wie das Wasserrad, Wurzel von „Schöpfung“ = Schöpfung/творение,
  „aus dem Vollen“ = aus der Fülle); die russische Zeile knüpft an Joh 1,16 an, Synodalübersetzung:
  «И от полноты Его все мы приняли и благодать на благодать».

## Besonderheit lijsen
Impressum und Datenschutzerklärung sind dort bisher nur deutsch (en/fr/it zeigen Deutsch). Für ru
vollständig übersetzen. en/fr/it in diesem Auftrag nicht ändern, aber im Bericht erwähnen.

## Test (Skript auf Englisch)
Für jede Seite und jede Unterseite: `?lang=ru` → HTTP 200, `<html lang="ru">`, keine PHP-Warnungen/
Notices, kein deutscher Fließtext übrig (Stichprobe), alle Schlüssel in de/en/fr/it/ru identisch,
`php -l` aller geänderten Dateien, de/en/fr/it weiterhin 200 und unverändert.

## Regeln
- Skripte und Code-Kommentare auf Englisch. Keine Passwörter in Dateien oder Ausgaben.
- Nichts committen. Keine anderen vHosts/Seiten ändern. Kein DNS.
- Bericht am Ende: je Seite geänderte Dateien, Backup-Pfad, Testergebnis, offene Punkte.
