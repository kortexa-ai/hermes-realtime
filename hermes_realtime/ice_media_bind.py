"""Bind direct media candidates to a worker's permitted UDP endpoint."""

import asyncio
import errno
import ipaddress
import re
import secrets
import socket
from dataclasses import dataclass
from functools import partial


@dataclass(frozen=True)
class IceMediaBind:
    address: str
    first_port: int
    last_port: int


def parse_ice_media_bind(value: str | None) -> IceMediaBind | None:
    if value is None or value == "":
        return None
    match = re.fullmatch(r"([0-9.]+):([0-9]{1,5})-([0-9]{1,5})", value) if isinstance(value, str) else None
    if not match:
        raise ValueError("HERMES_REALTIME_ICE_MEDIA_BIND must be IPv4:first-last")
    address = ipaddress.IPv4Address(match[1])
    first, last = int(match[2]), int(match[3])
    if address.is_unspecified or address.is_multicast or address.is_reserved or not 1024 <= first <= last <= 65535:
        raise ValueError("HERMES_REALTIME_ICE_MEDIA_BIND requires a unicast address and nonprivileged UDP ports")
    return IceMediaBind(str(address), first, last)


def _bind_socket(bind: IceMediaBind) -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        size = bind.last_port - bind.first_port + 1
        start = secrets.randbelow(size)
        for offset in range(size):
            port = bind.first_port + (start + offset) % size
            try:
                sock.bind((bind.address, port))
            except OSError as error:
                if error.errno != errno.EADDRINUSE:
                    raise
            else:
                sock.setblocking(False)
                return sock
        raise OSError(errno.EADDRINUSE, "Hermes ICE media ports are in use")
    except BaseException:
        sock.close()
        raise


async def _gather_bound_candidates(connection, bind, gather, component, addresses, timeout=5):
    from aioice import Candidate, TransportPolicy, stun, turn
    from aioice.candidate import candidate_foundation, candidate_priority
    from aioice.ice import StunProtocol, server_reflexive_candidate

    sock = _bind_socket(bind)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, turn.UDP_SOCKET_BUFFER_SIZE)
        _, protocol = await asyncio.get_running_loop().create_datagram_endpoint(
            lambda: StunProtocol(connection), sock=sock,
        )
    except BaseException:
        sock.close()
        raise

    candidate = Candidate(
        foundation=candidate_foundation("host", "udp", bind.address),
        component=component,
        transport="udp",
        priority=candidate_priority(component, "host"),
        host=bind.address,
        port=sock.getsockname()[1],
        type="host",
    )
    protocol.local_candidate = candidate
    # The connection owns the socket from here, including on call cancellation.
    connection._protocols.append(protocol)

    async def reflexive():
        if connection.stun_server is None:
            return None
        try:
            result, _ = await asyncio.wait_for(server_reflexive_candidate(protocol, connection.stun_server), timeout)
            return result
        except (OSError, TimeoutError, stun.TransactionError):
            return None

    # The pinned aioice gatherer still owns TURN allocations. An empty address
    # list prevents it from opening a second, unbounded set of host sockets.
    relay, reflex = await asyncio.gather(gather(component, [], timeout), reflexive())
    candidates = [candidate] if connection._transport_policy == TransportPolicy.ALL else []
    if reflex is not None:
        candidates.append(reflex)
    return [*candidates, *relay]


def bind_peer_media(peer, bind: IceMediaBind) -> None:
    dtls = {transceiver.receiver.transport for transceiver in peer.getTransceivers()}
    if peer.sctp:
        dtls.add(peer.sctp.transport)
    for transport in dtls:
        # aiortc 1.16 has no public port-range option. Scope its aioice
        # gatherer override to this connection and install it before gathering.
        connection = transport.transport.iceGatherer._connection
        connection.get_component_candidates = partial(
            _gather_bound_candidates, connection, bind, connection.get_component_candidates,
        )
