TEST KEYS ONLY: they are public and protect nothing.

The keys that the tests of `core/src/jwt.rs` sign their tokens with. Each file
is a PKCS#8 private key after one line that says what it is, made with OpenSSL 3:

```sh
note='TEST KEY ONLY, for the tests of core/src/jwt.rs: it is public and protects nothing.'
{ echo "$note"; openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048; } > rsa.pem
{ echo "$note"; openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256; } > ec.pem
```

The tests take the public halves from these files, so no other file has to
follow them.
