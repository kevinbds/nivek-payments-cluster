# Security

Please do not open a public issue for a vulnerability. Report it in private: on the **Security** tab of this repository, choose
**Report a vulnerability**. Say what an attacker needs, what they get, and how to see it happen.

Fixes go into `main` and the next release. Older releases get none.

## What is known and by design

These are limits of the project, written down in [docs/contracts.md](docs/contracts.md), and not vulnerabilities by themselves:

- The payments API, the control plane API and the queue have no authentication. In a browser only the page reaches them. On Linux the control
  plane listens on `127.0.0.1`, and everything else belongs in a private network behind a gateway.
- The object store accepts every request until it has credentials.
- The manifests trust every connection to Postgres inside the cluster. They are meant for generated payments, not for real ones.
- The page that embeds the cluster is trusted: it can read and end every pod.
- A device that joined runs the services that were sent to it, and can lie in their name. It can also publish on any subject when its service may
  reach the queue. [docs/nodes.md](docs/nodes.md#trust) says what it cannot do.

A way around one of the checks that do exist counts as a vulnerability. Examples are the signatures of the object store, the names of images
in a manifest, the address check of the control plane API, what a statement may read in `query`, and everything that a device that joined must
not reach.
