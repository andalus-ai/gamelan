# JWT signing keys

Gamelan only needs the **public** key to verify tokens
(`mp.jwt.verify.publickey.location`). The engine never signs tokens, so no
private key belongs in this repository or in a runtime jar.

## History

Until this change, `jwt/private-key.pem` was committed under both
`gamelan-runtime-standalone` and `gamelan-runtime-distributed` (the same key in
both) and was packaged into their jars. Removing the files does not remove them
from git history. Treat that key pair as **public and compromised**:

- Never trust `jwt/public-key.pem` from this repository outside a local
  development machine.
- Production profiles must set `GAMELAN_JWT_PUBLIC_KEY_LOCATION` and
  `GAMELAN_JWT_ISSUER` (the `%prod` profile of the distributed runtime already
  requires both).
- If the key pair was ever used for a real deployment, rotate it.

## Local development and tests

Generate a throwaway pair and keep the private half outside the repository:

```sh
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out "$TMPDIR/jwt-private.pem"
openssl pkey -in "$TMPDIR/jwt-private.pem" -pubout -out "$TMPDIR/jwt-public.pem"
GAMELAN_JWT_PUBLIC_KEY_LOCATION="$TMPDIR/jwt-public.pem" ...
```

`.gitignore` now rejects `*private*.pem`, `*private*.key`, `*.p12` and `*.jks`.

## Open follow-up

The committed `jwt/public-key.pem` is still the default trust anchor for
non-prod profiles of the distributed runtime, so a default-configured dev or
test engine still accepts tokens signed with the published private key. Removing
that default would make an unconfigured engine reject all tokens; that is a
behaviour change and is not made here.
