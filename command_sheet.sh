# Restrict permissions on newly created files in this shell.
umask 077

# On the sensor, generate a P-256 private key and certificate signing request.
# Keep sensor-2.key on the sensor; send only sensor-2.csr to the CA operator.
openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 \
  -nodes -keyout sensor-2.key -out sensor-2.csr -subj "/CN=sensor-2"

# At the CA, sign the request for 90 days using the existing CA serial file.
# The certificate is for client authentication and identifies sensor-2.
openssl x509 -req -in sensor-2.csr \
  -CA pki/ca.crt -CAkey pki/ca.key -CAserial pki/ca.srl \
  -out sensor-2.crt -days 90 -sha256 \
  -extfile <(printf '%s\n' \
    'basicConstraints=critical,CA:FALSE' \
    'keyUsage=critical,digitalSignature' \
    'extendedKeyUsage=clientAuth' \
    'subjectAltName=URI:urn:byz:sensor:sensor-2')