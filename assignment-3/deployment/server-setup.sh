#!/bin/bash
# Sets up an ingest server (Amazon Linux 2023), like Lab 1 / Assignment 1: Corretto 11, Tomcat 9 in /opt/tomcat9
# owned by ec2-user, the systemd service tomcat, the settings (setenv.sh) and the WAR.
# copy skitrak.war, a filled-in setenv.sh, tomcat.service and this script to the home directory, then:
#   sudo bash server-setup.sh
# running it again just installs the new WAR and settings
set -euo pipefail
cd "$(dirname "$0")"
TOMCAT=9.0.123
# the fast Apache CDN first; it only keeps the newest releases, so once newer 9.0.x ones ship this URL is a 404 and
# the archive (complete, but it crawled at a few KB/s on one of my servers) is the fallback
CDN=https://dlcdn.apache.org/tomcat/tomcat-9/v$TOMCAT/bin/apache-tomcat-$TOMCAT.tar.gz
URL=https://archive.apache.org/dist/tomcat/tomcat-9/v$TOMCAT/bin/apache-tomcat-$TOMCAT.tar.gz

dnf install -y java-11-amazon-corretto-headless
if [ ! -d /opt/tomcat9 ]; then
  curl -sSfO "$CDN" || curl -sSfO "$URL"
  curl -sSfO "$URL.sha512"   # the checksum always from the archive (small)
  sha512sum -c "apache-tomcat-$TOMCAT.tar.gz.sha512"
  tar xzf "apache-tomcat-$TOMCAT.tar.gz" -C /opt
  mv "/opt/apache-tomcat-$TOMCAT" /opt/tomcat9
  rm -rf /opt/tomcat9/webapps/{docs,examples,host-manager,manager}
  rm "apache-tomcat-$TOMCAT.tar.gz" "apache-tomcat-$TOMCAT.tar.gz.sha512"
fi
install -m 600 setenv.sh /opt/tomcat9/bin/setenv.sh
cp skitrak.war /opt/tomcat9/webapps/skitrak.war
chown -R ec2-user:ec2-user /opt/tomcat9
cp tomcat.service /etc/systemd/system/tomcat.service

systemctl daemon-reload
systemctl enable tomcat
systemctl restart tomcat
sleep 15
curl -s localhost:8080/skitrak/health; echo
