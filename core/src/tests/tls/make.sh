#!/bin/sh
# Makes the test certificates of this directory again (README.md).
set -eu
cd "$(dirname "$0")"
ec() { openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$1"; }
authority() { # <name> <subject>
  openssl req -x509 -new -key "$1-key.pem" -days 36500 -subj "/CN=$2" \
    -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign,cRLSign -out "$1.pem"
}
leaf() { # <name> <authority> <subject> <extensions>
  printf 'basicConstraints=CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n%s\n' "$4" >ext.cnf
  openssl req -new -key "$1-key.pem" -subj "/CN=$3" -out leaf.csr
  openssl x509 -req -in leaf.csr -CA "$2.pem" -CAkey "$2-key.pem" -CAcreateserial -days 36500 -extfile ext.cnf -out "$1.pem"
  rm leaf.csr ext.cnf "$2.srl"
}
server='extendedKeyUsage=serverAuth
subjectAltName=DNS:localhost,IP:127.0.0.1'
client='extendedKeyUsage=clientAuth'

ec ca-key.pem && authority ca 'Vejas test authority'
ec server-key.pem && leaf server ca localhost "$server"
# a second pair for a renewal, its key in SEC1
ec other-key.pem && openssl ec -in other-key.pem -out other-key.pem && leaf other ca localhost "$server"
# an RSA pair, its key in PKCS#1
openssl genrsa -traditional -out rsa-key.pem 2048 && leaf rsa ca localhost "$server"
ec client-ca-key.pem && authority client-ca 'Vejas test clients'
ec client-key.pem && leaf client client-ca 'a test client' "$client"
# a client of an authority the runtime is not given
ec stranger-ca-key.pem && authority stranger-ca 'another authority'
ec stranger-key.pem && leaf stranger stranger-ca 'a stranger' "$client"
# a pair whose certificate has ended, signed by itself: a life of seven days in
# 2020, its two dates UTCTime (the others end after 2049: GeneralizedTime)
ec ended-key.pem
openssl req -new -key ended-key.pem -subj /CN=localhost -out leaf.csr
printf '[ca]\ndefault_ca=c\n[c]\ndatabase=index\nnew_certs_dir=.\nserial=serial\ndefault_md=sha256\npolicy=p\nx509_extensions=e\n[p]\ncommonName=supplied\n[e]\n%s\n' "$server" >ca.cnf
: >index && echo 01 >serial
openssl ca -batch -notext -config ca.cnf -selfsign -keyfile ended-key.pem \
  -startdate 200101000000Z -enddate 200108000000Z -in leaf.csr -out ended.pem
rm leaf.csr ca.cnf index* serial* 01.pem
# signed by themselves, as a system with no authority has them: `req -x509`
# alone makes one that is an authority's own (CA:TRUE)
names='subjectAltName=DNS:localhost,IP:127.0.0.1'
ec self-ca-key.pem && openssl req -x509 -new -key self-ca-key.pem -days 36500 -subj /CN=localhost -addext "$names" -out self-ca.pem
ec self-key.pem && openssl req -x509 -new -key self-key.pem -days 36500 -subj /CN=localhost -addext basicConstraints=critical,CA:FALSE -addext "$names" -out self.pem
rm ca-key.pem client-ca-key.pem stranger-ca-key.pem
