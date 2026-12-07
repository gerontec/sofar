# heissa.de sitemap: most extreme grid value of the day from ortsnetz-auslastung.de (2026-12-07); errors to root
MAILTO=root
7 * * * * www-data /usr/bin/python3 -I /opt/ortsnetz-extrem/ortsnetz_extrem.py >/dev/null
