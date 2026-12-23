#!/bin/sh
# Puts the certificate in a trust store of its own, which is the only trust setting of both clients.
set -eu
keytool -importcert -noprompt -alias route127 -file /tls/certificate.pem \
  -keystore /tmp/trust.p12 -storetype PKCS12 -storepass changeit 2>/dev/null
# The limit stops a program that hangs.
for program in Admin Messages; do
  timeout 600 java -Djavax.net.ssl.trustStore=/tmp/trust.p12 -Djavax.net.ssl.trustStorePassword=changeit \
    -Dorg.slf4j.simpleLogger.defaultLogLevel=error -cp "target/classes:target/lib/*" "route127.$program" || {
    status=$?
    echo "route127.$program failed with exit code $status." >&2
    exit "$status"
  }
done
