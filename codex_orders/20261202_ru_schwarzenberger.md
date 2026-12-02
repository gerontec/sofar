# Auftrag: Russisch (ru) als fünfte Sprache NUR für schwarzenberger (/var/www/schwarzenberger)

Nur diese eine Seite. Umfang ist klein genug für einen Durchgang - NICHT abbrechen, nicht auf später verschieben.

1. Server: `ssh -l gh heissa.de` (immer -l gh, `scp -o User=gh`). Dateien gehören www-data: über Temp-Datei + `sudo install`.
   Backup existiert schon (*.bak_20261202_ru) - NICHT überschreiben, kein neues nötig.
2. `'ru' => 'Русский'` in $LANGS ergänzen; inc/lang/ru.php mit exakt denselben Schlüsseln wie inc/lang/de.php.
3. Übersetzung machst DU selbst (du bist das Sprachmodell), vollständig, Schlüssel für Schlüssel aus de.php.
   Kein externer Übersetzungsdienst. Firmen-, Personen-, Ortsnamen, Adressen, Telefon, E-Mail unverändert.
   Inline-HTML in den Werten beibehalten.
4. Sprachabhängige Stellen für ru erweitern (hreflang, Umschalter, books.heissa.de-Links → bei ru &lang=en,
   CC-Lizenz deed.ru). Vorarbeiten eines früheren Laufs evtl. unter /tmp/ru-i18n/ (nur als Hilfe, prüfen).

5. Test (Skript englisch): alle Unterseiten mit ?lang=ru → 200, <html lang="ru">, keine PHP-Warnungen,
   Schlüssel de/en/fr/it/ru identisch, php -l; de/en/fr/it weiter 200.
6. Kurzer Bericht. Nichts committen, nur /var/www/schwarzenberger ändern.
