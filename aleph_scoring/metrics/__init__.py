import asyncio
import functools
import logging
import re
import socket
import statistics
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from ipaddress import IPv4Address, IPv6Address, IPv6Network, ip_address
from random import shuffle
from typing import (
    Any,
    Awaitable,
    Callable,
    Dict,
    Generator,
    Iterable,
    List,
    Literal,
    Optional,
    Sequence,
    Tuple,
    TypeVar,
    Union,
)
from urllib.parse import urlparse

import aiohttp
import pyasn
from aleph.sdk import AlephHttpClient
from aleph_message.models import ItemHash
from cachetools import TTLCache
from icmplib import async_ping
from icmplib.exceptions import SocketPermissionError
from pydantic import BaseModel, ValidationError, validator
from urllib3.util import Url, parse_url

from aleph_scoring.config import settings
from aleph_scoring.issue_codes import IssueCode
from aleph_scoring.metrics.asn import get_asn_database
from aleph_scoring.metrics.models import (
    AlephNodeMetrics,
    CcnMetrics,
    CrnMetrics,
    NodeMetrics,
)
from aleph_scoring.types.vm_type import VmType

logger = logging.getLogger(__name__)

_DNS_CACHE = TTLCache(
    maxsize=4096, ttl=settings.DNS_CACHE_TTL_SECONDS
)

# Global variable used to aggregate the metrics over time
MetricsLogKey = Literal["core_channel_nodes", "compute_resource_nodes"]

CCN_AGGREGATE_PATH = (
    "{url}api/v0/aggregates/0xF45f6F13BF2A2Eb6Afa83FCC9e530DcF238b5D74.json"
    "?keys=corechannel"
)

CCN_FILE_DOWNLOAD_PATH = (
    "{url}api/v0/storage/raw/"
    "50645d4ccfddb7540e7bb17ffa5609ec8a980e588e233f0e2c4451f6f9da6ebd"
)

IP4_SERVICE_URLS = ["https://v4.ident.me/", "https://api.ipify.org/"]
CRN_DIAGNOSTIC_VM_PATH = "{url}vm/" + settings.DIAGNOSTIC_VM_ITEM_HASH


TimeoutGenerator = Callable[[], aiohttp.ClientTimeout]


@dataclass
class CcnSessions:
    ipv4: aiohttp.ClientSession
    any_ip: aiohttp.ClientSession


@dataclass
class CrnSessions:
    ipv4: aiohttp.ClientSession
    ipv6: aiohttp.ClientSession
    any_ip: aiohttp.ClientSession


def timeout_generator(
    total: float, connect: float, sock_connect: float, sock_read: float
) -> TimeoutGenerator:
    timeout = aiohttp.ClientTimeout(
        total=total,
        connect=connect,
        sock_connect=sock_connect,
        sock_read=sock_read,
    )
    return lambda: timeout


class NodeInfo(BaseModel):
    url: Url
    hash: str

    @validator("hash")
    def hash_format(cls, v) -> str:
        if len(v) != 64:
            raise ValueError("must have a length of 64")
        try:
            # Parse as hexadecimal using int()
            int(v, 16)
        except ValueError:
            raise ValueError("must be hexadecimal")
        return v


def get_api_node_urls(raw_data: Dict[str, Any]) -> Generator[NodeInfo, None, None]:
    """Extract CCN urls from node data."""
    for node in raw_data["nodes"]:
        multiaddress = node["multiaddress"]
        match = re.findall(r"/ip4/([\d\\.]+)/.*", multiaddress)
        if match:
            ip = match[0]
            yield NodeInfo(
                url=parse_url(f"http://{ip}:4024/"),
                hash=node["hash"],
            )


def get_compute_resource_node_urls(
    raw_data: Dict[str, Any],
) -> Generator[NodeInfo, None, None]:
    """Extract CRN node urls the node data."""
    for node in raw_data["resource_nodes"]:
        addr = node["address"].strip("/")
        if addr:
            if not addr.startswith("https://"):
                addr = "https://" + addr
            url: Url = parse_url(addr + "/")
            if url.query:
                logger.warning("Unsupported url for node %s", node["hash"])
            yield NodeInfo(
                url=url,
                hash=node["hash"],
            )


async def measure_http_latency(
    session: aiohttp.ClientSession,
    url: str,
    timeout_seconds=settings.HTTP_REQUEST_TIMEOUT,
    return_output: bool = False,
    return_json: bool = True,
    expected_status: Union[int, Tuple[int, ...]] = 200,
    return_headers: bool = False,
) -> Tuple[Optional[float], Optional[Any]]:
    latency: Optional[float] = None
    output: Optional[Any] = None
    accepted_statuses = (
        expected_status if isinstance(expected_status, tuple) else (expected_status,)
    )
    try:
        async with asyncio.timeout(timeout_seconds):
            start = time.perf_counter()
            async with session.get(url) as resp:
                if resp.status not in accepted_statuses:
                    raise aiohttp.ClientResponseError(
                        resp.request_info,
                        resp.history,
                        status=resp.status,
                        message="Wrong status code",
                    )
                # Measure latency to the response headers, before reading the
                # body, so body size does not skew the reading.
                latency = time.perf_counter() - start
                try:
                    if return_headers:
                        output = resp.headers
                        await resp.read()
                    elif return_output:
                        try:
                            output = (
                                await resp.json() if return_json else await resp.text()
                            )
                        except (ValueError, TypeError, aiohttp.ContentTypeError) as e:
                            logger.debug(
                                "Invalid response body from %s: %s: %s",
                                url,
                                type(e).__name__,
                                e,
                            )
                            output = None
                    else:
                        # Drain the body so the connection returns to the shared
                        # keep-alive pool. Releasing an unread response closes the
                        # connection, forcing a fresh handshake into the next
                        # measurement's latency.
                        await resp.read()
                except (aiohttp.ClientError, OSError, asyncio.TimeoutError) as e:
                    logger.debug(
                        "Error reading response body from %s: %s: %s",
                        url,
                        type(e).__name__,
                        e,
                    )
                logger.debug("Success when fetching %s", url)
                return latency, output
    except asyncio.TimeoutError:
        # Headers can be valid even if the body read times out. Keep the
        # latency measurement instead of discarding it.
        if latency is not None:
            logger.debug("Body read timed out for %s", url)
            return latency, output
        return None, None
    except (
        aiohttp.ClientResponseError,
        aiohttp.ClientConnectorError,
        aiohttp.ServerDisconnectedError,
        aiohttp.ClientOSError,
        ConnectionResetError,
        OSError,
    ) as e:
        logger.debug("Error fetching %s: %s: %s", url, type(e).__name__, e)
        return None, None


async def measure_latency_samples(
    session: aiohttp.ClientSession,
    url: str,
    *,
    samples: Optional[int] = None,
    **kwargs,
) -> Tuple[Optional[float], Optional[Any]]:
    """Measure latency multiple times and return the median and first output."""
    sample_count = max(1, samples if samples is not None else settings.LATENCY_SAMPLES)
    latencies: List[float] = []
    output: Optional[Any] = None
    for _ in range(sample_count):
        latency, sample_output = await measure_http_latency(session, url, **kwargs)
        if latency is None:
            continue
        latencies.append(latency)
        if output is None:
            output = sample_output
    if not latencies:
        return None, None
    return statistics.median(latencies), output


def get_crn_version_from_headers(headers: Optional[Any]) -> Optional[str]:
    """Extract the aleph-vm version from a response Server header."""
    if not headers:
        return None
    if hasattr(headers, "getall"):
        server_values = headers.getall("Server", [])
    else:
        server_values = [headers.get("Server")]
    for server in server_values:
        if not server:
            continue
        version: List[str] = re.findall(r"^aleph-vm/(.*)$", server)
        if version and version[0]:
            return version[0]
    return None


def get_url_domain(url: str) -> str:
    domain = urlparse(url).netloc
    return domain.split(":")[0]  # Remove port


async def _resolve_domain(
    domain: str, family: socket.AddressFamily, version: int
) -> Optional[str]:
    cache_key = (family, domain)
    if cache_key in _DNS_CACHE:
        return _DNS_CACHE[cache_key]

    try:
        address = ip_address(domain)
    except ValueError:
        try:
            addrinfo = await asyncio.get_running_loop().getaddrinfo(
                domain, None, family=family
            )
            result = addrinfo[0][4][0] if addrinfo else None
        except (socket.gaierror, OSError):
            result = None
    else:
        result = str(address) if address.version == version else None

    _DNS_CACHE[cache_key] = result
    return result


async def get_ipv4(url: str) -> Optional[str]:
    domain = get_url_domain(url)
    return await _resolve_domain(domain, socket.AF_INET, 4)


async def get_ipv6(url: str) -> Optional[str]:
    domain = get_url_domain(url)
    return await _resolve_domain(domain, socket.AF_INET6, 6)


def get_executable_ipv6(
    crn_ipv6_range: IPv6Network, vm_type: VmType, item_hash: ItemHash
) -> IPv6Address:
    ipv6_elems = crn_ipv6_range.exploded.split(":")[:4]
    ipv6_elems += [str(vm_type.value)]

    # Add the item hash of the VM as the last 44 bits of the IPv6 address.
    # We expect the VM interface to be set up to use the "1" address of the /124 subnet.
    ipv6_elems += [item_hash[0:4], item_hash[4:8], item_hash[8:11] + "1"]

    return IPv6Address(":".join(ipv6_elems))


async def ping(
    ip_address: Union[IPv4Address, IPv6Address], count: int
) -> Optional[float]:
    """Ping an IP address and return the minimum response time in seconds.

    Falls back to a privileged (raw) ICMP socket when unprivileged ICMP is
    unavailable, e.g. in containers where ``net.ipv4.ping_group_range`` does
    not allow the service's group.
    """
    result = None
    for privileged in (False, True):
        try:
            result = await async_ping(
                address=str(ip_address),
                count=count,
                timeout=2,
                privileged=privileged,
            )
            break
        except SocketPermissionError:
            if privileged:
                raise
            logger.debug(
                "Unprivileged ICMP unavailable for %s; retrying privileged",
                ip_address,
            )
    if result is not None and result.is_alive:
        return result.min_rtt / 1000  # Result is in milliseconds

    logger.debug("Ping %s timed out", str(ip_address))
    return None


async def ping_vm(crn_url: str, vm_hash: ItemHash) -> Optional[float]:
    """Ping a VM over IPv6 and return the minimum response time in seconds.

    The current implementation only sends one ping packet, so the result
    is the response time of the single packet. Failures are logged and
    reported as ``None``: the metric is diagnostic and must not invalidate
    the latencies already measured for the node.
    """
    try:
        crn_ipv6: Optional[str] = await get_ipv6(crn_url)
        if not crn_ipv6:
            return None

        crn_ipv6_range = IPv6Network(crn_ipv6, strict=False)
        vm_ipv6: IPv6Address = get_executable_ipv6(
            crn_ipv6_range=crn_ipv6_range, vm_type=VmType.microvm, item_hash=vm_hash
        )

        min_response_time = await ping(
            vm_ipv6, count=max(1, settings.ICMP_PING_COUNT)
        )
    except Exception:
        logger.warning(
            "Could not ping diagnostic VM for %s; ignoring ping latency",
            crn_url,
            exc_info=True,
        )
        return None

    if min_response_time:
        logger.debug(
            "VM %s is reachable over IPv6, pinged in %.2f seconds",
            vm_ipv6,
            min_response_time,
        )
    else:
        logger.debug("VM %s is not reachable over IPv6", vm_ipv6)

    return min_response_time


async def lookup_asn(
    asn_db: pyasn.pyasn, url: str
) -> Union[Tuple[str, str], Tuple[None, None]]:
    ip_addr = await get_ipv4(url)
    if ip_addr is None:
        logger.info("Could not determine IP address for %s", url)
        return None, None
    asn = asn_db.lookup(ip_addr)[0]
    if asn is None:
        logger.info("ASN lookup for (%s) %s did not return a result", ip_addr, url)
        return None, None

    return asn, asn_db.get_as_name(asn)


class CcnBuildInfo(BaseModel):
    python_version: str
    version: str


# Pydantic class to parse json to object
class CcnApiMetricsResponse(BaseModel):
    pyaleph_build_info: Optional[CcnBuildInfo] = None
    pyaleph_status_sync_pending_txs_total: Optional[int] = None
    pyaleph_status_sync_pending_messages_total: Optional[int] = None
    pyaleph_status_chain_eth_height_remaining_total: Optional[int] = None

    class Config:
        allow_population_by_field_name = True

    def version(self) -> Optional[str]:
        if self.pyaleph_build_info:
            return self.pyaleph_build_info.version
        return None


async def get_ccn_metrics(
    asn_db: pyasn.pyasn,
    node_info: NodeInfo,
    *,
    sessions: CcnSessions,
) -> CcnMetrics:
    """Fetch or measure the metrics of a Core Channel Node."""
    url = node_info.url.url
    asn, as_name = await lookup_asn(asn_db, url)

    # Latency measurements must be sequential per node for accurate readings.
    # The metrics.json call returns both its latency and its content so the
    # node is only queried once for it.
    base_latency_ipv4 = (
        await measure_latency_samples(
            sessions.ipv4, f"{url}api/v0/info/public.json"
        )
    )[0]
    metrics_latency, json_text = await measure_latency_samples(
        sessions.any_ip,
        f"{url}metrics.json",
        return_output=True,
    )
    aggregate_latency = (
        await measure_latency_samples(
            sessions.any_ip, CCN_AGGREGATE_PATH.format(url=url)
        )
    )[0]
    file_download_latency = (
        await measure_latency_samples(
            sessions.any_ip, CCN_FILE_DOWNLOAD_PATH.format(url=url)
        )
    )[0]

    try:
        json_object = (
            CcnApiMetricsResponse.parse_obj(json_text)
            if json_text is not None
            else CcnApiMetricsResponse()
        )
    except (ValidationError, ValueError, TypeError) as e:
        logger.warning(
            "Invalid metrics payload from %s: %s: %s", url, type(e).__name__, e
        )
        json_object = CcnApiMetricsResponse()
    version = json_object.version()

    measured_at = datetime.now(tz=timezone.utc)

    return CcnMetrics(
        measured_at=measured_at.timestamp(),
        node_id=node_info.hash,
        url=url,
        asn=int(asn) if asn else None,
        as_name=as_name,
        version=version,
        base_latency=base_latency_ipv4,
        base_latency_ipv4=base_latency_ipv4,
        metrics_latency=metrics_latency,
        aggregate_latency=aggregate_latency,
        file_download_latency=file_download_latency,
        txs_total=json_object.pyaleph_status_sync_pending_txs_total,
        pending_messages=json_object.pyaleph_status_sync_pending_messages_total,
        eth_height_remaining=json_object.pyaleph_status_chain_eth_height_remaining_total,
    )


@dataclass
class NodeConfig:
    """Subset of a node's /status/config we record for scoring."""

    node_hash: Optional[str] = None
    ipv6_pool: Optional[str] = None


async def fetch_node_config(
    session: aiohttp.ClientSession, node_url: str, timeout_seconds: int
) -> NodeConfig:
    """Fetch the node_hash and VM IPv6 pool the node reports at /status/config.

    ``node_hash`` verifies a node really serves its own identity: a node that
    points its domain at someone else's server returns that server's node_hash.

    ``ipv6_pool`` is ``networking.IPV6_ADDRESS_POOL`` — the range the node
    allocates VM addresses from. It is distinct from the node's own access
    IPv6 (the AAAA record): some operators give the node a default IPv6 for
    access and route a separate range for VMs, so the pool is the address that
    matters for IPv6 stability and duplicate detection.
    """
    url = f"{node_url}status/config"
    try:
        async with asyncio.timeout(timeout_seconds):
            async with session.get(url) as resp:
                resp.raise_for_status()
                config = await resp.json()
                networking = config.get("networking") or {}
                return NodeConfig(
                    node_hash=config.get("node_hash"),
                    ipv6_pool=networking.get("IPV6_ADDRESS_POOL"),
                )
    except (
        aiohttp.ClientResponseError,
        aiohttp.ClientConnectorError,
        aiohttp.ServerDisconnectedError,
        aiohttp.ClientOSError,
        ConnectionResetError,
        OSError,
        asyncio.TimeoutError,
        ValueError,
        TypeError,
        AttributeError,
    ) as e:
        logger.debug("Error fetching config from %s: %s: %s", url, type(e).__name__, e)
        return NodeConfig()


async def fetch_supported_features(
    session: aiohttp.ClientSession, node_url: str, timeout_seconds: int
) -> Optional[List[str]]:
    """Fetch the list of features supported by a node."""
    url = f"{node_url}about/usage/system"
    try:
        async with asyncio.timeout(timeout_seconds):
            async with session.get(url) as resp:
                resp.raise_for_status()
                system_info_raw = await resp.json()
                return system_info_raw["properties"]["cpu"].get("features", None)
    except (KeyError, TypeError, ValueError, AttributeError) as e:
        logger.debug("Invalid response when fetching features from %s: %s", url, e)
        return None
    except (
        aiohttp.ClientResponseError,
        aiohttp.ClientConnectorError,
        aiohttp.ServerDisconnectedError,
        aiohttp.ClientOSError,
        ConnectionResetError,
        OSError,
        asyncio.TimeoutError,
    ) as e:
        logger.debug(
            "Error fetching features from %s: %s: %s", url, type(e).__name__, e
        )
        return None


def crn_measurement_codes(
    *,
    ipv4: Optional[str],
    ipv6: Optional[str],
    version: Optional[str],
    base_latency: Optional[float],
    base_latency_ipv4: Optional[float],
    diagnostic_vm_latency: Optional[float],
    full_check_latency: Optional[float],
) -> List[IssueCode]:
    """Derive per-measurement diagnostic codes from this cycle's results.

    Codes are inferred from which probes returned no value, so no exception
    plumbing is needed. Granularity is per-probe (a failure, not its cause).
    """
    codes: List[IssueCode] = []
    if ipv4 is None:
        codes.append(IssueCode.DNS_IPV4_FAIL)
    if ipv6 is None:
        codes.append(IssueCode.DNS_IPV6_FAIL)
    if base_latency_ipv4 is None:
        codes.append(IssueCode.IPV4_CHECK_FAILED)
    if base_latency is None:
        codes.append(IssueCode.IPV6_CHECK_FAILED)
    if version is None:
        codes.append(IssueCode.VERSION_UNAVAILABLE)
    if diagnostic_vm_latency is None:
        codes.append(IssueCode.DIAG_VM_UNREACHABLE)
    if full_check_latency is None:
        codes.append(IssueCode.FULL_CHECK_FAILED)
    return codes


async def get_crn_metrics(
    asn_db: pyasn.pyasn,
    node_info: NodeInfo,
    *,
    sessions: CrnSessions,
) -> CrnMetrics:
    """Fetch or measure the metrics of a Compute Resource Node.

    Any unexpected error is caught and reported as a minimal record carrying
    UNKNOWN_MEASUREMENT_ERROR, so a single node's failure neither aborts the run
    nor silently drops the node from the published metrics.
    """
    try:
        return await _measure_crn_metrics(asn_db, node_info, sessions=sessions)
    except Exception:
        logger.exception(
            "Unexpected error measuring CRN %s (%s)",
            node_info.hash,
            node_info.url.url,
        )
        return CrnMetrics(
            measured_at=datetime.now(tz=timezone.utc).timestamp(),
            node_id=node_info.hash,
            url=node_info.url.url,
            asn=None,
            as_name=None,
            version=None,
            base_latency=None,
            base_latency_ipv4=None,
            diagnostic_vm_latency=None,
            full_check_latency=None,
            codes=[int(IssueCode.UNKNOWN_MEASUREMENT_ERROR)],
        )


async def _measure_crn_metrics(
    asn_db: pyasn.pyasn,
    node_info: NodeInfo,
    *,
    sessions: CrnSessions,
) -> CrnMetrics:
    """Fetch or measure the metrics of a Compute Resource Node."""
    url = node_info.url.url
    asn, as_name = await lookup_asn(asn_db, url)

    # Record the resolved IPs so IP stability can be scored over time
    ipv4 = await get_ipv4(url)
    ipv6 = await get_ipv6(url)

    # The /about/login response carries the version in the Server header.
    # Reuse the first probe for version and base latency instead of issuing a
    # separate request with retries.
    base_latency, base_headers = await measure_latency_samples(
        sessions.ipv6,
        f"{url}about/login",
        expected_status=(200, 401, 403),
        return_headers=True,
    )
    version = get_crn_version_from_headers(base_headers)

    diagnostic_vm_latency = (
        await measure_latency_samples(
            sessions.ipv6,
            CRN_DIAGNOSTIC_VM_PATH.format(url=url),
            timeout_seconds=10,
        )
    )[0]

    if diagnostic_vm_latency is not None:
        diagnostic_vm_ping_latency = await ping_vm(
            crn_url=node_info.url.url,
            vm_hash=ItemHash(settings.DIAGNOSTIC_VM_ITEM_HASH),
        )
    else:
        diagnostic_vm_ping_latency = None

    full_check_latency = (
        await measure_latency_samples(
            sessions.ipv6, f"{url}status/check/fastapi", timeout_seconds=20
        )
    )[0]
    features_supported = await fetch_supported_features(
        sessions.ipv6, url, timeout_seconds=5
    )
    base_latency_ipv4 = (
        await measure_latency_samples(
            sessions.ipv4, f"{url}about/login", expected_status=(200, 401, 403)
        )
    )[0]
    node_config = await fetch_node_config(sessions.any_ip, url, timeout_seconds=5)

    measured_at = datetime.now(tz=timezone.utc)

    codes = crn_measurement_codes(
        ipv4=ipv4,
        ipv6=ipv6,
        version=version,
        base_latency=base_latency,
        base_latency_ipv4=base_latency_ipv4,
        diagnostic_vm_latency=diagnostic_vm_latency,
        full_check_latency=full_check_latency,
    )

    return CrnMetrics(
        measured_at=measured_at.timestamp(),
        node_id=node_info.hash,
        url=url,
        asn=int(asn) if asn else None,
        as_name=as_name,
        version=version,
        base_latency=base_latency,
        base_latency_ipv4=base_latency_ipv4,
        diagnostic_vm_latency=diagnostic_vm_latency,
        full_check_latency=full_check_latency,
        diagnostic_vm_ping_latency=diagnostic_vm_ping_latency,
        features=features_supported or [],
        ipv4=ipv4,
        ipv6=ipv6,
        ipv6_pool=node_config.ipv6_pool,
        config_node_hash=node_config.node_hash,
        codes=[int(c) for c in codes],
    )


M = TypeVar("M", bound=AlephNodeMetrics)



async def collect_node_metrics(
    node_infos: Iterable[NodeInfo],
    # The sessions argument of get_ccn_metrics/get_crn_metrics is bound via
    # functools.partial before this is called, so the remaining signature is
    # (asn_db, node_info).
    metrics_function: Callable[[pyasn.pyasn, NodeInfo], Awaitable[M]],
    semaphore: Optional[asyncio.Semaphore] = None,
) -> Sequence[Union[M, BaseException]]:
    asn_db = get_asn_database()
    node_infos_list = list(node_infos)
    total = len(node_infos_list)
    completed = 0
    if semaphore is None:
        semaphore = asyncio.Semaphore(
            max(1, settings.MAX_CONCURRENT_MEASUREMENTS)
        )
    lock = asyncio.Lock()

    async def tracked(node_info: NodeInfo) -> M:
        nonlocal completed
        async with semaphore:
            try:
                return await metrics_function(asn_db, node_info)
            except Exception:
                # gather(return_exceptions=True) would otherwise swallow this
                # silently; log it before it is returned as a result value.
                logger.exception("Failed to measure node %s", node_info.hash)
                raise
            finally:
                async with lock:
                    completed += 1
                    if completed % 50 == 0 or completed == total:
                        logger.info("Progress: %d/%d nodes measured", completed, total)

    return await asyncio.gather(
        *[tracked(node_info) for node_info in node_infos_list],
        return_exceptions=True,
    )


def _make_connector(family: socket.AddressFamily) -> aiohttp.TCPConnector:
    # `limit` is kept above the concurrency limit so that idle keep-alive
    # connections (held for `keepalive_timeout`) do not starve new hosts: with
    # limit_per_host=1, up to the configured number of hosts are active at
    # once while previously-measured connections linger in the pool.
    return aiohttp.TCPConnector(
        family=family,
        keepalive_timeout=30,
        limit=100,
        limit_per_host=1,
    )


async def collect_all_ccn_metrics(
    node_data: Dict[str, Any],
    *,
    semaphore: Optional[asyncio.Semaphore] = None,
) -> Sequence[CcnMetrics | BaseException]:
    node_infos = list(get_api_node_urls(node_data))
    shuffle(node_infos)  # Avoid artifacts from the order in the list
    timeout = timeout_generator(
        total=60.0, connect=10.0, sock_connect=10.0, sock_read=60.0
    )
    async with (
        aiohttp.ClientSession(
            timeout=timeout(), connector=_make_connector(socket.AF_INET)
        ) as s_ipv4,
        aiohttp.ClientSession(
            timeout=timeout(), connector=_make_connector(socket.AF_UNSPEC)
        ) as s_any,
    ):
        sessions = CcnSessions(ipv4=s_ipv4, any_ip=s_any)
        bound_fn = functools.partial(get_ccn_metrics, sessions=sessions)
        return await collect_node_metrics(
            node_infos=node_infos,
            metrics_function=bound_fn,
            semaphore=semaphore,
        )


async def collect_all_crn_metrics(
    node_data: Dict[str, Any],
    *,
    semaphore: Optional[asyncio.Semaphore] = None,
) -> Sequence[CrnMetrics | BaseException]:
    node_infos = list(get_compute_resource_node_urls(node_data))
    shuffle(node_infos)  # Avoid artifacts from the order in the list
    timeout = timeout_generator(
        total=60.0, connect=10.0, sock_connect=10.0, sock_read=60.0
    )
    async with (
        aiohttp.ClientSession(
            timeout=timeout(), connector=_make_connector(socket.AF_INET)
        ) as s_ipv4,
        aiohttp.ClientSession(
            timeout=timeout(), connector=_make_connector(socket.AF_INET6)
        ) as s_ipv6,
        aiohttp.ClientSession(
            timeout=timeout(), connector=_make_connector(socket.AF_UNSPEC)
        ) as s_any,
    ):
        sessions = CrnSessions(ipv4=s_ipv4, ipv6=s_ipv6, any_ip=s_any)
        bound_fn = functools.partial(get_crn_metrics, sessions=sessions)
        return await collect_node_metrics(
            node_infos=node_infos,
            metrics_function=bound_fn,
            semaphore=semaphore,
        )


async def get_aleph_nodes() -> Dict:
    for attempt in range(3):
        try:
            async with asyncio.timeout(30):
                async with AlephHttpClient(api_server=settings.NODE_DATA_HOST) as client:
                    return await client.fetch_aggregate(
                        address=settings.NODE_DATA_ADDR,
                        key="corechannel",
                    )
        except Exception as e:
            if attempt == 2:
                raise
            delay = 2**attempt
            logger.warning(
                "Could not fetch Aleph node data (attempt %d/3): %s; retrying in %ds",
                attempt + 1,
                e,
                delay,
            )
            await asyncio.sleep(delay)
    raise RuntimeError("unreachable")


async def collect_server_metadata(asn_db: pyasn.pyasn) -> Tuple[str, int, str]:
    def is_valid_ip4(ip: str) -> bool:
        return bool(re.match(r"\d+\.\d+\.\d+\.\d+", ip))

    async def get_ip4_from_service() -> str:
        """Get the public IPv4 of this system by calling a third-party service"""
        for ip4_service_url in IP4_SERVICE_URLS:
            try:
                async with asyncio.timeout(settings.HTTP_REQUEST_TIMEOUT):
                    async with aiohttp.ClientSession() as session:
                        async with session.get(ip4_service_url) as resp:
                            resp.raise_for_status()
                            ip = await resp.text()

                            if is_valid_ip4(ip):
                                return ip
                            else:
                                raise ValueError(
                                    f"Response does not match IPv4 format: {ip}"
                                )
            except (aiohttp.ClientConnectorError, asyncio.TimeoutError) as error:
                logger.warning(f"Could not connect to {ip4_service_url}: {error}")
                continue
        else:
            raise ValueError("Could not determine public IPv4 address")

    ip_address = None
    for attempt in range(3):
        try:
            ip_address = await get_ip4_from_service()
            break
        except Exception as e:
            if attempt == 2:
                raise
            delay = 2**attempt
            logger.warning(
                "Could not determine public IPv4 (attempt %d/3): %s; retrying in %ds",
                attempt + 1,
                e,
                delay,
            )
            await asyncio.sleep(delay)
    if ip_address is None:
        raise ValueError("Could not determine public IPv4 address")
    # lookup_asn does not work for localhost
    asn = asn_db.lookup(ip_address)[0]
    as_name = asn_db.get_as_name(asn)

    return ip_address, asn, as_name


async def collect_all_node_metrics() -> NodeMetrics:
    # Scoring server info
    ip_address, asn, as_name = await collect_server_metadata(get_asn_database())

    # Aleph node metrics
    aleph_nodes = await get_aleph_nodes()
    logger.debug("Fetched node data")

    # CCN and CRN metrics are measured concurrently; both share one semaphore
    # so the total number of in-flight node measurements stays bounded.
    semaphore = asyncio.Semaphore(max(1, settings.MAX_CONCURRENT_MEASUREMENTS))
    ccn_metrics, crn_metrics = await asyncio.gather(
        collect_all_ccn_metrics(aleph_nodes, semaphore=semaphore),
        collect_all_crn_metrics(aleph_nodes, semaphore=semaphore),
    )
    logger.debug("Fetched node metrics")

    return NodeMetrics(
        server=ip_address,
        server_asn=asn,
        server_as_name=as_name,
        ccn=list(m for m in ccn_metrics if isinstance(m, CcnMetrics)),
        crn=list(m for m in crn_metrics if isinstance(m, CrnMetrics)),
    )


async def measure_node_performance() -> NodeMetrics:
    logger.debug("Measuring node performance")
    node_metrics = await collect_all_node_metrics()
    return node_metrics


def measure_node_performance_sync() -> NodeMetrics:
    return asyncio.run(measure_node_performance())
