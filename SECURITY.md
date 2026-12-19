# Security

Please do not open a public issue for a vulnerability. Report it privately through GitHub:
**Security → Report a vulnerability** on this repository. You will get an answer within a few days.

In scope: anything that lets someone read data about other clients, lift or bypass the published limits
for everyone, reach methods outside `ALLOWED_METHODS`, or make the gateway crash or exhaust memory.
Out of scope: volumetric DDoS (handled by Cloudflare in front of the gateway).

Please give the request you sent, what you expected and what happened. We will credit you in the fix
unless you prefer otherwise.
