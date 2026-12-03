import asyncio
import socket

import pytest
from aiortc import RTCConfiguration, RTCPeerConnection

from hermes_realtime.ice_media_bind import bind_peer_media, parse_ice_media_bind


def test_optional_ice_media_bind_rejects_unsafe_ranges():
    assert parse_ice_media_bind("") is None
    for value in ("0.0.0.0:63000-63127", "127.0.0.1:22-80", "127.0.0.1:63000-62999"):
        with pytest.raises(ValueError):
            parse_ice_media_bind(value)


@pytest.mark.asyncio
async def test_bound_candidates_carry_an_actual_data_channel():
    bind = parse_ice_media_bind("127.0.0.1:63200-63263")
    caller = RTCPeerConnection(RTCConfiguration(iceServers=[]))
    answerer = RTCPeerConnection(RTCConfiguration(iceServers=[]))
    payload = asyncio.get_running_loop().create_future()

    @answerer.on("datachannel")
    def on_channel(channel):
        @channel.on("message")
        def on_message(message):
            payload.set_result(message)

    try:
        channel = caller.createDataChannel("oai-events")

        @channel.on("open")
        def on_open():
            channel.send("bounded UDP")

        bind_peer_media(caller, bind)
        await caller.setLocalDescription(await caller.createOffer())
        await answerer.setRemoteDescription(caller.localDescription)
        bind_peer_media(answerer, bind)
        await answerer.setLocalDescription(await answerer.createAnswer())
        await caller.setRemoteDescription(answerer.localDescription)

        ports = set()
        for peer in (caller, answerer):
            lines = [line.split() for line in peer.localDescription.sdp.splitlines() if line.startswith("a=candidate:")]
            assert lines and all(line[4] == "127.0.0.1" for line in lines)
            ports.update(int(line[5]) for line in lines)
        assert len(ports) == 2 and all(63200 <= port <= 63263 for port in ports)
        assert await asyncio.wait_for(payload, timeout=5) == "bounded UDP"
    finally:
        await asyncio.gather(caller.close(), answerer.close())


@pytest.mark.asyncio
async def test_media_bind_refuses_to_fall_back_when_the_range_is_busy():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as occupied:
        occupied.bind(("127.0.0.1", 0))
        port = occupied.getsockname()[1]
        peer = RTCPeerConnection(RTCConfiguration(iceServers=[]))
        try:
            peer.createDataChannel("oai-events")
            bind_peer_media(peer, parse_ice_media_bind(f"127.0.0.1:{port}-{port}"))
            with pytest.raises(OSError, match="ICE media ports are in use"):
                await peer.setLocalDescription(await peer.createOffer())
        finally:
            await peer.close()
