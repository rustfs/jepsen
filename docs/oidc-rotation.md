# Per-node OIDC signing key rotation

Run the workload from the Jepsen control machine against the suite's disposable Linux nodes. Each RustFS node must be able to reach the control machine at the advertised hostname and the fixture's ephemeral TCP port. The controller must be able to resolve the same name. The Docker Compose control service is named `control`.

```sh
lein run test --topology 4x4 --workload oidc-jwks-rotation \
  --oidc-advertise-host control --ssh-private-key /root/.ssh/id_ed25519
```

The workload starts an embedded OpenID discovery and JWKS endpoint before RustFS starts. Each run creates two RSA signing keys and one subject. Both tokens carry the same issuer, subject and audience. Only the public discovery document and the active public key are available over HTTP. The fixture allows its own HTTP origin in the test nodes' outbound configuration. Every STS request goes directly to a RustFS node. Only its outcome enters the history.

During faults the client exercises STS with the original key. After Jepsen heals the cluster, the checker requires the following ordered history.

1. Every node grants a session to the original token. A successful response must contain a full set of unexpired credentials and the expected subject.
2. The provider's JWKS publishes only the replacement key. The first node must grant a session to the replacement token.
3. The provider returns HTTP 503 for discovery and JWKS. The first node must still verify the replacement token. Every other node must still verify the original token it cached.
4. The provider returns to service. Every node must grant a session to the replacement token, then return an explicit STS identity denial for the still-valid original token.

While a node learns the replacement key, a prior authentication denial can be retried for up to 90 seconds. This accounts for short refresh intervals and is a test deadline. The workload checks outcomes around key rotation and an observed provider outage. Long-term cache expiry requires a separate test. Disconnects, malformed success responses and generic 5xx errors cannot satisfy an identity assertion. The checker also rejects missing, extra, or out-of-order observations and requires at least two distinct nodes.
