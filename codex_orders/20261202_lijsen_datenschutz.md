# Nachauftrag lijsen.heissa.de: Datenschutzerklärung im Original

Regel des Auftraggebers: IMMER ORIGINAL MIGRIEREN.
Die Datenschutzerklärung auf https://lijsen.heissa.de/ wurde im ersten Lauf durch eine Kurzfassung ersetzt.
Das ist falsch. Ersetze sie durch die vollständige, wörtliche Datenschutzerklärung von
https://lijsen.solvis-partner.de/ (Rohdaten liegen schon in /home/gh/Dokumente/lijsen_import/, sonst neu holen).

- Server: `ssh -l gh heissa.de` (immer -l gh, `scp -o User=gh`), Seite /var/www/lijsen. Vorher Backup
  /var/www/lijsen.bak_20261202 (falls schon vorhanden: .bak_20261202b).
- Übersetzungen machst DU selbst (du bist das Sprachmodell), vollständig; KEINEN externen Übersetzungsdienst aufrufen und nicht wegen der Übersetzung abbrechen. Das Backup /var/www/lijsen.bak_20261202 existiert schon, nicht überschreiben.
- Deutsch wörtlich und vollständig (nicht kürzen, nicht umformulieren, auch wenn Abschnitte zu Trackern/
  Cookies/Hoster nicht mehr zutreffen). en/fr/it vollständige Übersetzungen davon. Schlüssel in allen
  vier inc/lang/*.php identisch halten.
- Impressum gegen das Original prüfen: muss ebenfalls wörtlich vollständig sein (Platzhalter "XXX" bleibt).
- Test: alle vier Sprachen HTTP 200, keine PHP-Warnungen, Schlüssel vollständig (Skript englisch).
- Bericht: welche Abschnitte der Original-Datenschutzerklärung nicht mehr zur neuen Seite passen.
- Nichts committen, nur /var/www/lijsen ändern.
