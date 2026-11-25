from ipaddress import IPv6Address

import aiohttp
import pytest
from aleph_message.models import ItemHash
from icmplib.exceptions import SocketPermissionError
from urllib3.util import parse_url

from aleph_scoring import metrics
from aleph_scoring.issue_codes import IssueCode
from aleph_scoring.metrics import (
    NodeInfo,
    crn_measurement_codes,
    fetch_node_config,
    fetch_supported_features,
    get_ccn_metrics,
    get_crn_metrics,
    get_crn_version_from_headers,
)


def _kwargs(**overrides):
    base = dict(
        ipv4="1.2.3.4",
        ipv6="2a01::1",
        version="1.0.0",
        base_latency=0.1,
        base_latency_ipv4=0.1,
        diagnostic_vm_latency=0.1,
        full_check_latency=0.1,
    )
    base.update(overrides)
    return base


@pytest.mark.parametrize(
    "overrides, expected",
    [
        ({}, []),  # everything succeeded -> no codes
        ({"ipv4": None}, [IssueCode.DNS_IPV4_FAIL]),
        ({"ipv6": None}, [IssueCode.DNS_IPV6_FAIL]),
        ({"base_latency_ipv4": None}, [IssueCode.IPV4_CHECK_FAILED]),
        ({"base_latency": None}, [IssueCode.IPV6_CHECK_FAILED]),
        ({"version": None}, [IssueCode.VERSION_UNAVAILABLE]),
        ({"diagnostic_vm_latency": None}, [IssueCode.DIAG_VM_UNREACHABLE]),
        ({"full_check_latency": None}, [IssueCode.FULL_CHECK_FAILED]),
    ],
)
def test_crn_measurement_codes_single(overrides, expected):
    assert crn_measurement_codes(**_kwargs(**overrides)) == expected


def test_crn_measurement_codes_all_failed():
    codes = crn_measurement_codes(
        ipv4=None,
        ipv6=None,
        version=None,
        base_latency=None,
        base_latency_ipv4=None,
        diagnostic_vm_latency=None,
        full_check_latency=None,
    )
    assert codes == [
        IssueCode.DNS_IPV4_FAIL,
        IssueCode.DNS_IPV6_FAIL,
        IssueCode.IPV4_CHECK_FAILED,
        IssueCode.IPV6_CHECK_FAILED,
        IssueCode.VERSION_UNAVAILABLE,
        IssueCode.DIAG_VM_UNREACHABLE,
        IssueCode.FULL_CHECK_FAILED,
    ]


@pytest.mark.asyncio
async def test_get_crn_metrics_reports_unexpected_error(monkeypatch):
    async def boom(*args, **kwargs):
        raise RuntimeError("kaboom")

    monkeypatch.setattr(metrics, "_measure_crn_metrics", boom)
    node = NodeInfo(url=parse_url("https://crn.example/"), hash="a" * 64)

    result = await get_crn_metrics(None, node, sessions=None)

    assert result.node_id == "a" * 64
    assert result.url == "https://crn.example/"
    assert result.codes == [int(IssueCode.UNKNOWN_MEASUREMENT_ERROR)]
    assert result.base_latency is None


class _FakeResponse:
    def __init__(self, payload):
        self._payload = payload

    def raise_for_status(self):
        pass

    async def json(self):
        return self._payload

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class _FakeSession:
    """Session whose get() yields a fixed payload, or raises on request."""

    def __init__(self, payload=None, error=None):
        self._payload = payload
        self._error = error

    def get(self, url):
        if self._error is not None:
            raise self._error
        return _FakeResponse(self._payload)


@pytest.mark.asyncio
async def test_fetch_node_config_extracts_hash_and_pool():
    session = _FakeSession(
        {
            "node_hash": "b" * 64,
            "networking": {"IPV6_ADDRESS_POOL": "2607:5300:203:8300::/56"},
        }
    )
    config = await fetch_node_config(session, "https://crn.example/", timeout_seconds=5)

    assert config.node_hash == "b" * 64
    assert config.ipv6_pool == "2607:5300:203:8300::/56"


@pytest.mark.asyncio
async def test_fetch_node_config_missing_networking_block():
    session = _FakeSession({"node_hash": "c" * 64})
    config = await fetch_node_config(session, "https://crn.example/", timeout_seconds=5)

    assert config.node_hash == "c" * 64
    assert config.ipv6_pool is None


@pytest.mark.asyncio
async def test_fetch_node_config_on_error_returns_empty():
    session = _FakeSession(error=aiohttp.ClientOSError("down"))
    config = await fetch_node_config(session, "https://crn.example/", timeout_seconds=5)

    assert config.node_hash is None
    assert config.ipv6_pool is None


@pytest.mark.asyncio
async def test_ping_falls_back_to_privileged(monkeypatch):
    calls = []

    class _Result:
        is_alive = True
        min_rtt = 12.0

    async def _fake_ping(**kwargs):
        calls.append(kwargs["privileged"])
        if not kwargs["privileged"]:
            raise SocketPermissionError(False)
        return _Result()

    monkeypatch.setattr(metrics, "async_ping", _fake_ping)

    latency = await metrics.ping(IPv6Address("2a01:db8::1"), count=1)

    assert latency == pytest.approx(0.012)
    assert calls == [False, True]


@pytest.mark.asyncio
async def test_ping_vm_returns_none_when_ping_fails(monkeypatch):
    async def _boom(*args, **kwargs):
        raise RuntimeError("no ICMP permission")

    async def _get_ipv6(_url):
        return "2a01:db8::1"

    monkeypatch.setattr(metrics, "get_ipv6", _get_ipv6)
    monkeypatch.setattr(metrics, "ping", _boom)

    result = await metrics.ping_vm("https://crn.example/", ItemHash("a" * 64))

    assert result is None


def test_get_crn_version_from_headers():
    assert get_crn_version_from_headers({"Server": "aleph-vm/1.2.3"}) == "1.2.3"
    assert get_crn_version_from_headers({"Server": "nginx"}) is None
    assert get_crn_version_from_headers(None) is None


@pytest.mark.asyncio
async def test_measure_latency_samples_uses_median(monkeypatch):
    values = iter([0.1, 0.3, 0.2])
    calls = []

    async def _fake_latency(session, url, **kwargs):
        calls.append(kwargs)
        return next(values), {"ok": True}

    monkeypatch.setattr(metrics, "measure_http_latency", _fake_latency)

    latency, output = await metrics.measure_latency_samples(
        session=None, url="https://node.example/", samples=3, return_output=True
    )

    assert latency == pytest.approx(0.2)
    assert output == {"ok": True}
    assert len(calls) == 3


@pytest.mark.asyncio
async def test_get_ccn_metrics_keeps_latency_on_invalid_payload(monkeypatch):
    async def _fake_lookup(*args, **kwargs):
        return 1, "test-asn"

    async def _fake_latency(session, url, **kwargs):
        if kwargs.get("return_output"):
            return 0.2, []
        return 0.1, None

    monkeypatch.setattr(metrics, "lookup_asn", _fake_lookup)
    monkeypatch.setattr(metrics, "measure_latency_samples", _fake_latency)

    node = NodeInfo(url=parse_url("http://1.2.3.4:4024/"), hash="a" * 64)
    result = await get_ccn_metrics(
        None, node, sessions=metrics.CcnSessions(ipv4=None, any_ip=None)
    )

    assert result.metrics_latency == pytest.approx(0.2)
    assert result.base_latency == pytest.approx(0.1)
    assert result.version is None


@pytest.mark.asyncio
async def test_get_crn_metrics_uses_base_headers_for_version(monkeypatch):
    async def _fake_lookup(*args, **kwargs):
        return 1, "test-asn"

    async def _fake_ipv4(_url):
        return "1.2.3.4"

    async def _fake_ipv6(_url):
        return "2a01:db8::1"

    async def _fake_latency(session, url, **kwargs):
        if "about/login" in url:
            return 0.1, {"Server": "aleph-vm/1.2.3"}
        return 0.2, None

    async def _fake_ping(*args, **kwargs):
        return None

    async def _fake_config(*args, **kwargs):
        return metrics.NodeConfig(node_hash="b" * 64, ipv6_pool="2a01::/64")

    async def _fake_features(*args, **kwargs):
        return []

    monkeypatch.setattr(metrics, "lookup_asn", _fake_lookup)
    monkeypatch.setattr(metrics, "get_ipv4", _fake_ipv4)
    monkeypatch.setattr(metrics, "get_ipv6", _fake_ipv6)
    monkeypatch.setattr(metrics, "measure_latency_samples", _fake_latency)
    monkeypatch.setattr(metrics, "ping_vm", _fake_ping)
    monkeypatch.setattr(metrics, "fetch_node_config", _fake_config)
    monkeypatch.setattr(metrics, "fetch_supported_features", _fake_features)

    node = NodeInfo(url=parse_url("https://crn.example/"), hash="a" * 64)
    result = await get_crn_metrics(
        None,
        node,
        sessions=metrics.CrnSessions(ipv4=None, ipv6=None, any_ip=None),
    )

    assert result.version == "1.2.3"
    assert result.base_latency == pytest.approx(0.1)
    assert result.diagnostic_vm_latency == pytest.approx(0.2)
    assert result.full_check_latency == pytest.approx(0.2)
    assert int(IssueCode.UNKNOWN_MEASUREMENT_ERROR) not in result.codes


class _InvalidJsonResponse(_FakeResponse):
    async def json(self):
        raise ValueError("invalid json")


class _InvalidJsonSession(_FakeSession):
    def get(self, url):
        return _InvalidJsonResponse(None)


@pytest.mark.asyncio
async def test_fetch_node_config_invalid_json_returns_empty():
    config = await fetch_node_config(
        _InvalidJsonSession(), "https://crn.example/", timeout_seconds=5
    )

    assert config.node_hash is None
    assert config.ipv6_pool is None


@pytest.mark.asyncio
async def test_fetch_supported_features_invalid_json_returns_none():
    features = await fetch_supported_features(
        _InvalidJsonSession(), "https://crn.example/", timeout_seconds=5
    )

    assert features is None
