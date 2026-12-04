#!/usr/bin/env bash
# Prepares a MySQL service container for the tests: a certificate for 127.0.0.1 from a test CA
# of its own (MySQL's generated certificates fail verification on Python 3.13+), and partial
# revokes, which are off by default. Usage: prepare-mysql.sh <container id>; needs
# MYSQL_PASSWORD (root's) and exports MYSQL_TEST_SSL_CA through GITHUB_ENV.
set -euo pipefail
container="$1"
mkdir -p certs && cd certs
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=mysqldb-mcp-server test CA" \
  -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" \
  -keyout ca-key.pem -out ca.pem
openssl req -newkey rsa:2048 -nodes -subj "/CN=localhost" -keyout server-key.pem -out server.csr
printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nauthorityKeyIdentifier=keyid\nbasicConstraints=CA:FALSE\nextendedKeyUsage=serverAuth\n' > ext.cnf
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial -days 1 \
  -extfile ext.cnf -out server-cert.pem
for file in ca.pem server-cert.pem server-key.pem; do
  docker exec -i "$container" sh -c "cat > /var/lib/mysql/test-$file && chown mysql:mysql /var/lib/mysql/test-$file" < "$file"
done
docker exec "$container" mysql -h127.0.0.1 -uroot -p"$MYSQL_PASSWORD" -e \
  "SET GLOBAL ssl_ca = 'test-ca.pem', ssl_cert = 'test-server-cert.pem', ssl_key = 'test-server-key.pem'; ALTER INSTANCE RELOAD TLS; SET GLOBAL partial_revokes = ON"
echo "MYSQL_TEST_SSL_CA=$PWD/ca.pem" >> "$GITHUB_ENV"
