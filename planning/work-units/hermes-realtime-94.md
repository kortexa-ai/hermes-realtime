# Bounded ICE ports for direct Realtime

[hermes-realtime#94](https://github.com/kortexa-ai/hermes-realtime/issues/94)
owns the media bind on Snappy. [livekit.server#6](https://github.com/kortexa-ai/livekit.server/issues/6)
owns the relay peer and port policy.

- Keep the default ICE behavior for gateways with no explicit media bind.
- Qualify the configured address and ports with a real ICE and data-channel
  connection before enabling the shared TURN peer route. Confirm a complete
  direct call and a complete relayed call through the tracked API endpoint.
