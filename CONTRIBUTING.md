# Contributing

Thanks for helping. This gateway serves a public endpoint, so every change is reviewed for three
things: privacy, availability and honesty of the published policy.

## Setup

```sh
npm ci
npm run check   # TypeScript checks the JSDoc annotations of src/ and scripts/
npm test        # no network needed: the tests start fake nodes on 127.0.0.1
```

To try a change against real nodes, point the gateway at them with the environment variables listed in
the README and run `node scripts/live-check.mjs http://127.0.0.1:8750 57073`.

## Rules the code must keep

- **Nothing about a client is stored or logged.** No IP address, header, wallet, method parameter or
  response may reach stdout, stderr or the disk. Counters are keyed by `ClientKeys` only. The test
  `nothing about the client reaches the output` must keep passing; extend it if you add output.
- **Nothing about a client goes upstream.** Upstream requests are built from `method` and `params`
  only, with the fixed `HEADERS` of `src/upstream.mjs`. Never forward incoming headers.
- **A null answer is not "pruned".** Only relay a call to a history provider when our node said the
  data is pruned, or when it confirmed that the transaction or block is older than its window.
- **The pages describe the code.** Limits, providers and windows on the landing page and in the policy
  come from `src/config.mjs`. If you change what the policy promises, bump `POLICY_VERSION`.
- **Every limit answers clearly.** HTTP 429 with `Retry-After`, or JSON-RPC `-32005`, with a message a
  developer can act on.

## Style

- ES modules, no build step, no runtime dependency besides `ws`.
- Public functions and classes carry JSDoc types; `npm run check` must pass.
- Comments explain *why*. Keep functions small enough to test without a network.
- Every bug fix comes with a test that fails without it.

## Pull requests

Describe what changes for users of the endpoint (limits, methods, privacy) and how you tested it. CI
runs the type check, the tests on Node 22 and 24, and `npm audit`.
