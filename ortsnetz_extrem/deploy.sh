#!/bin/sh
# Deploy to heissa (run on the dell): script to /opt/ortsnetz-extrem, hourly cron as www-data,
# page netzextrem.php to /home/www (https://heissa.de/netzextrem.php).
set -e
cd "$(dirname "$0")"
python3 -m py_compile ortsnetz_extrem.py
scp -q -o User=gh ortsnetz_extrem.py cron.d netzextrem.php heissa.de:/tmp/
ssh -l gh heissa.de 'set -e
sudo install -d -o root -g root -m 755 /opt/ortsnetz-extrem
sudo install -o root -g root -m 755 /tmp/ortsnetz_extrem.py /opt/ortsnetz-extrem/ortsnetz_extrem.py
sudo install -d -o www-data -g www-data -m 755 /var/lib/ortsnetz-extrem
sudo install -o root -g root -m 644 /tmp/cron.d /etc/cron.d/ortsnetz-extrem
php -l /tmp/netzextrem.php >/dev/null
sudo install -o www-data -g www-data -m 644 /tmp/netzextrem.php /home/www/netzextrem.php
rm -f /tmp/ortsnetz_extrem.py /tmp/cron.d /tmp/netzextrem.php
echo deployed'
