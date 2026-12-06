import argparse
import asyncio
import contextlib
import getpass
import logging
import os
import signal
import sys
import threading
import time
import urllib.parse
from typing import Any, TypedDict

from aiohttp import ClientSession, ClientTimeout, TCPConnector
from prometheus_client import start_http_server
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily, REGISTRY
from sagemcom_api.client import SagemcomClient
from sagemcom_api.const import DEFAULT_TIMEOUT, DEFAULT_USER_AGENT
from sagemcom_api.enums import ApiMode, EncryptionMethod

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger("sagemcom_exporter")
logging.getLogger("backoff").setLevel(logging.WARNING)

SAGEMCOM_NS = [{"name": "gtw", "uri": "http://sagemcom.com/gateway-data"}]
DEFAULT_INTERFACE_TYPES = ("Ethernet", "Optical")


class InterfaceStats(TypedDict):
    interface: str
    bytes_recv: int
    bytes_sent: int
    packets_recv: int
    packets_sent: int


def _parse_bool_env(value: str | None, default: bool) -> bool:
    if value is None:
        return default
    return value.strip().lower() in ("1", "true", "yes", "on")


def _parse_host_and_ssl(host_or_url: str, ssl: bool) -> tuple[str, bool]:
    """Normalize a host or URL into (hostname[:port], use_ssl)."""
    raw = host_or_url.strip()
    if "://" in raw:
        parsed = urllib.parse.urlparse(raw)
        host = parsed.netloc or parsed.path.strip("/")
        return host, ssl or (parsed.scheme.lower() == "https")
    return raw.strip("/"), ssl


def _parse_encryption_method(value: str) -> EncryptionMethod | None:
    normalized = value.strip().upper()
    if normalized == "AUTO":
        return None
    return EncryptionMethod(normalized)


def _parse_interface_types(value: str) -> tuple[str, ...]:
    types = tuple(part.strip() for part in value.split(",") if part.strip())
    if not types:
        raise ValueError("At least one interface type must be specified")
    return types


async def _discover_interfaces(
    client: SagemcomClient, iface_type: str
) -> dict[str, str]:
    """Discover interfaces under Device/<iface_type>/Interfaces."""
    try:
        raw_interfaces = await client.get_value_by_xpath(
            f"Device/{iface_type}/Interfaces",
            options={"nss": SAGEMCOM_NS},
            ignore_unknown_paths=True,
        )
    except TypeError:
        return {}

    if not raw_interfaces:
        return {}

    if isinstance(raw_interfaces, dict):
        raw_interfaces = (
            raw_interfaces.get("interfaces")
            or raw_interfaces.get("interface")
            or [raw_interfaces]
        )

    if not isinstance(raw_interfaces, list):
        return {}

    interfaces: dict[str, str] = {}
    for interface in raw_interfaces:
        if not isinstance(interface, dict):
            continue
        if "ifc_name" in interface:
            if_name = interface.get("ifc_name")
        else:
            if_name = interface.get("name") or interface.get("alias")
        uid = interface.get("uid")
        if if_name and uid is not None:
            interfaces[str(if_name)] = (
                f"Device/{iface_type}/Interfaces/Interface[@uid='{uid}']/Stats"
            )
    return interfaces


class SagemcomCollector:
    def __init__(
        self,
        host: str,
        username: str,
        password: str,
        host_label: str,
        *,
        encryption_method: EncryptionMethod | None = None,
        ssl: bool = False,
        verify_ssl: bool = True,
        interface_types: tuple[str, ...] = DEFAULT_INTERFACE_TYPES,
    ) -> None:
        self.host = host
        self.username = username
        self.password = password
        self.host_label = host_label
        self.encryption_method = encryption_method
        self.ssl = ssl
        self.verify_ssl = verify_ssl
        self.interface_types = interface_types
        self._client: SagemcomClient | None = None
        self._http_session: ClientSession | None = None
        self._loop = asyncio.new_event_loop()
        self._lock = threading.Lock()

    async def _create_and_login_client(self) -> SagemcomClient:
        http_session = ClientSession(
            headers={"User-Agent": DEFAULT_USER_AGENT},
            timeout=ClientTimeout(DEFAULT_TIMEOUT),
            connector=TCPConnector(force_close=True, verify_ssl=self.verify_ssl),
        )
        self._http_session = http_session
        client = SagemcomClient(
            host=self.host,
            username=self.username,
            password=self.password,
            authentication_method=self.encryption_method,
            session=http_session,
            ssl=self.ssl,
            verify_ssl=self.verify_ssl,
            api_mode=ApiMode.AUTO,
        )
        try:
            if self.encryption_method is None:
                detected = await client.get_encryption_method()
                if detected is None:
                    raise RuntimeError(
                        "Unable to determine a supported authentication encryption method"
                    )
                logger.info("Detected Sagemcom encryption method: %s", detected.value)
            await client.login()
            return client
        except Exception:
            with contextlib.suppress(Exception):
                await client.close()
                await http_session.close()
            self._http_session = None
            raise

    async def _poll_once(self, client: SagemcomClient) -> list[InterfaceStats]:
        interfaces: dict[str, str] = {}
        for iface_type in self.interface_types:
            interfaces.update(await _discover_interfaces(client, iface_type))

        if not interfaces:
            return []

        stats_by_iface = await client.get_values_by_xpaths(
            interfaces,
            options={"nss": SAGEMCOM_NS},
            ignore_unknown_paths=True,
        )

        results: list[InterfaceStats] = []
        for if_name, payload in stats_by_iface.items():
            if not isinstance(payload, dict):
                continue
            stats = payload.get("stats", payload)
            if not isinstance(stats, dict):
                continue
            results.append(
                {
                    "interface": if_name,
                    "bytes_recv": int(stats["bytes_received"]),
                    "bytes_sent": int(stats["bytes_sent"]),
                    "packets_recv": int(stats["packets_received"]),
                    "packets_sent": int(stats["packets_sent"]),
                }
            )
        return results

    async def _collect_stats_async(self) -> list[InterfaceStats]:
        if self._client is None:
            self._client = await self._create_and_login_client()

        try:
            return await self._poll_once(self._client)
        except Exception as first_err:
            logger.warning(
                "Initial poll failed (%s), re-opening session and retrying", first_err
            )
            with contextlib.suppress(Exception):
                await self._client.close()
            if self._http_session is not None:
                with contextlib.suppress(Exception):
                    await self._http_session.close()
                self._http_session = None
            self._client = None
            self._client = await self._create_and_login_client()
            return await self._poll_once(self._client)

    def _collect_stats(self) -> list[InterfaceStats]:
        with self._lock:
            return self._loop.run_until_complete(self._collect_stats_async())

    def close(self) -> None:
        with self._lock:
            if self._client is not None:
                with contextlib.suppress(Exception):
                    self._loop.run_until_complete(self._client.close())
                self._client = None
            if self._http_session is not None:
                with contextlib.suppress(Exception):
                    self._loop.run_until_complete(self._http_session.close())
                self._http_session = None
            if not self._loop.is_closed():
                self._loop.close()

    def collect(self):
        scrape_start = time.monotonic()

        up_metric = GaugeMetricFamily(
            "sagemcom_up",
            "Whether the last scrape of the Sagemcom router succeeded (1 = success, 0 = failure).",
            labels=["host"],
        )
        scrape_duration = GaugeMetricFamily(
            "sagemcom_scrape_duration_seconds",
            "Duration of the Sagemcom router scrape in seconds.",
            labels=["host"],
        )
        rx_bytes = CounterMetricFamily(
            "sagemcom_interface_receive_bytes_total",
            "Total bytes received on the interface.",
            labels=["host", "interface"],
        )
        tx_bytes = CounterMetricFamily(
            "sagemcom_interface_transmit_bytes_total",
            "Total bytes transmitted on the interface.",
            labels=["host", "interface"],
        )
        rx_packets = CounterMetricFamily(
            "sagemcom_interface_receive_packets_total",
            "Total packets received on the interface.",
            labels=["host", "interface"],
        )
        tx_packets = CounterMetricFamily(
            "sagemcom_interface_transmit_packets_total",
            "Total packets transmitted on the interface.",
            labels=["host", "interface"],
        )

        try:
            stats = self._collect_stats()
            for row in stats:
                labels = [self.host_label, row["interface"]]
                rx_bytes.add_metric(labels, row["bytes_recv"])
                tx_bytes.add_metric(labels, row["bytes_sent"])
                rx_packets.add_metric(labels, row["packets_recv"])
                tx_packets.add_metric(labels, row["packets_sent"])
            up_metric.add_metric([self.host_label], 1)
        except Exception as exc:
            logger.error("Scrape failed: %s", exc)
            up_metric.add_metric([self.host_label], 0)
        finally:
            scrape_duration.add_metric([self.host_label], time.monotonic() - scrape_start)

        yield up_metric
        yield scrape_duration
        yield rx_bytes
        yield tx_bytes
        yield rx_packets
        yield tx_packets


def resolve_config(argv: list[str] | None = None) -> dict[str, Any]:
    parser = argparse.ArgumentParser(description="Sagemcom Interface Prometheus Exporter")
    parser.add_argument(
        "--host",
        "--url",
        dest="host",
        default=os.environ.get("SAGEMCOM_HOST") or os.environ.get("SAGEMCOM_URL") or "192.168.2.1",
        help="Sagemcom router host or URL (default: SAGEMCOM_HOST or 192.168.2.1)",
    )
    parser.add_argument(
        "-u",
        "--username",
        default=os.environ.get("SAGEMCOM_USERNAME", "admin"),
        help="Router username (default: SAGEMCOM_USERNAME or admin)",
    )
    parser.add_argument(
        "--host-label",
        default=os.environ.get("SAGEMCOM_HOST_LABEL", "sagemcom"),
        help="Prometheus host label (default: SAGEMCOM_HOST_LABEL or sagemcom)",
    )
    parser.add_argument(
        "--encryption-method",
        default=os.environ.get("SAGEMCOM_ENCRYPTION_METHOD", "auto"),
        choices=["auto", "MD5", "MD5_NONCE", "SHA512", "NONE"],
        type=lambda v: "auto" if v.strip().lower() == "auto" else v.strip().upper(),
        help="Password encryption method (default: SAGEMCOM_ENCRYPTION_METHOD or auto)",
    )
    parser.add_argument(
        "--ssl",
        action="store_true",
        default=_parse_bool_env(os.environ.get("SAGEMCOM_SSL"), False),
        help="Use HTTPS when connecting to the router (default: SAGEMCOM_SSL or false)",
    )
    parser.add_argument(
        "--no-verify-ssl",
        action="store_false",
        dest="verify_ssl",
        default=_parse_bool_env(os.environ.get("SAGEMCOM_VERIFY_SSL"), True),
        help="Disable TLS certificate verification (default: SAGEMCOM_VERIFY_SSL or true)",
    )
    parser.add_argument(
        "--interfaces",
        default=os.environ.get("SAGEMCOM_INTERFACES", ",".join(DEFAULT_INTERFACE_TYPES)),
        help=(
            "Comma-separated TR-181 interface categories under Device/<Type>/Interfaces "
            "(default: SAGEMCOM_INTERFACES or Ethernet,Optical)"
        ),
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("EXPORTER_PORT", "9780")),
        help="Metrics listen port (default: EXPORTER_PORT or 9780)",
    )
    args = parser.parse_args(argv)

    password = os.environ.get("SAGEMCOM_PASSWORD")
    if password is None:
        if sys.stdin.isatty():
            password = getpass.getpass("Sagemcom password: ")
        else:
            raise RuntimeError("SAGEMCOM_PASSWORD environment variable is required")

    host, use_ssl = _parse_host_and_ssl(args.host, args.ssl)
    return {
        "host": host,
        "username": args.username,
        "password": password,
        "host_label": args.host_label,
        "encryption_method": _parse_encryption_method(args.encryption_method),
        "ssl": use_ssl,
        "verify_ssl": args.verify_ssl,
        "interface_types": _parse_interface_types(args.interfaces),
        "port": args.port,
    }


def main() -> None:
    config = resolve_config()

    collector = SagemcomCollector(
        host=config["host"],
        username=config["username"],
        password=config["password"],
        host_label=config["host_label"],
        encryption_method=config["encryption_method"],
        ssl=config["ssl"],
        verify_ssl=config["verify_ssl"],
        interface_types=config["interface_types"],
    )
    REGISTRY.register(collector)
    start_http_server(config["port"])
    logger.info("Sagemcom Prometheus exporter listening on :%d/metrics", config["port"])

    stop_event = threading.Event()

    def _handle_signal(signum: int, _frame: Any) -> None:
        logger.info("Received signal %s, shutting down Sagemcom Prometheus exporter", signum)
        stop_event.set()

    signal.signal(signal.SIGINT, _handle_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_signal)

    try:
        stop_event.wait()
    finally:
        collector.close()


if __name__ == "__main__":
    main()
