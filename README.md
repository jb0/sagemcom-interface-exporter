# Sagemcom Interface Prometheus Exporter

A lightweight Prometheus exporter that polls Sagemcom routers for interface bandwidth, packet, error, discard, and link-status metrics alongside router uptime and metadata.

Powered by [`python-sagemcom-api`](https://github.com/iMicknl/python-sagemcom-api). See that repository for supported router models, firmware compatibility, and authentication/encryption methods (`MD5`, `MD5_NONCE`, `SHA512`, `NONE`, or `auto`).

![Sagemcom Grafana Dashboard](grafana/grafana-dashboard.png)



## Exposed Metrics

| Metric                                       | Type    | Labels                                   | Description                                     |
| -------------------------------------------- | ------- | ---------------------------------------- | ----------------------------------------------- |
| `sagemcom_up`                                | Gauge   | `host`                                   | `1` if the last scrape succeeded, `0` otherwise |
| `sagemcom_scrape_duration_seconds`           | Gauge   | `host`                                   | Duration of the router scrape in seconds        |
| `sagemcom_device_uptime_seconds`             | Gauge   | `host`                                   | Router uptime in seconds                        |
| `sagemcom_device_reboots_total`              | Counter | `host`                                   | Total number of router reboots                  |
| `sagemcom_device_info`                       | Gauge   | `host`, `model_name`, `software_version` | Router model and firmware info (`1`)            |
| `sagemcom_interface_up`                      | Gauge   | `host`, `interface`                      | Operational link state (`1` = up, `0` = down)   |
| `sagemcom_interface_current_bit_rate_mbps`   | Gauge   | `host`, `interface`                      | Current negotiated bit rate in Mbps             |
| `sagemcom_interface_receive_bytes_total`     | Counter | `host`, `interface`                      | Total bytes received                            |
| `sagemcom_interface_transmit_bytes_total`    | Counter | `host`, `interface`                      | Total bytes transmitted                         |
| `sagemcom_interface_receive_packets_total`   | Counter | `host`, `interface`                      | Total packets received                          |
| `sagemcom_interface_transmit_packets_total`  | Counter | `host`, `interface`                      | Total packets transmitted                       |
| `sagemcom_interface_receive_errors_total`    | Counter | `host`, `interface`                      | Total receive errors                            |
| `sagemcom_interface_transmit_errors_total`   | Counter | `host`, `interface`                      | Total transmit errors                           |
| `sagemcom_interface_receive_discards_total`  | Counter | `host`, `interface`                      | Total received packets discarded                |
| `sagemcom_interface_transmit_discards_total` | Counter | `host`, `interface`                      | Total transmitted packets discarded             |

## Configuration

| CLI Flag              | Environment Variable            | Default            | Description                                                                  |
| --------------------- | ------------------------------- | ------------------ | ---------------------------------------------------------------------------- |
| `--host`, `--url`     | `SAGEMCOM_HOST`, `SAGEMCOM_URL` | `192.168.2.1`      | Router hostname/IP or full URL (`http://...` / `https://...`)                |
| `-u`, `--username`    | `SAGEMCOM_USERNAME`             | `admin`            | Router login username                                                        |
| -                     | `SAGEMCOM_PASSWORD`             | -                  | Router login password (prompted if TTY)                                      |
| `--host-label`        | `SAGEMCOM_HOST_LABEL`           | `sagemcom`         | Value for the Prometheus `host` label                                        |
| `--encryption-method` | `SAGEMCOM_ENCRYPTION_METHOD`    | `auto`             | Password hash method: `auto`, `MD5`, `MD5_NONCE`, `SHA512`, or `NONE`        |
| `--ssl`               | `SAGEMCOM_SSL`                  | `false`            | Use HTTPS (auto-enabled for `https://` URLs)                                 |
| `--no-verify-ssl`     | `SAGEMCOM_VERIFY_SSL`           | `true`             | Disable TLS certificate verification                                         |
| `--interfaces`        | `SAGEMCOM_INTERFACES`           | `Ethernet,Optical` | Comma-separated TR-181 interface categories under `Device/<Type>/Interfaces` |
| `--port`              | `EXPORTER_PORT`                 | `9780`             | HTTP listen port for `/metrics`                                              |
| -                     | `LOG_LEVEL`                     | `INFO`             | Python logging level                                                         |

> **Tip:** Once you know your router's encryption method (for example, `SHA512` on Bell GigaHub), set `SAGEMCOM_ENCRYPTION_METHOD=SHA512` to log in directly without `auto` probing.

## Docker Compose

```yaml
services:
  sagemcom-exporter:
    image: ghcr.io/jb0/sagemcom-interface-exporter:dev
    container_name: sagemcom-interface-exporter
    restart: unless-stopped
    environment:
      - SAGEMCOM_URL=http://192.168.2.1
      - SAGEMCOM_USERNAME=admin
      - SAGEMCOM_PASSWORD=your-router-password
      - SAGEMCOM_ENCRYPTION_METHOD=SHA512
      - SAGEMCOM_HOST_LABEL=gw1
      - EXPORTER_PORT=9780
    ports:
      - "9780:9780"
```

Start with:

```bash
docker compose up -d
```

## Prometheus Configuration

Add a scrape job to your `prometheus.yml` (adjust `targets` to the exporter's hostname/IP, or `sagemcom-exporter:9780` if Prometheus runs on the same Docker network):

```yaml
scrape_configs:
  - job_name: "sagemcom"
    static_configs:
      - targets: ["localhost:9780"]
```

## Running Manually

Set up the virtual environment:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Run with CLI flags (prompts for password if `SAGEMCOM_PASSWORD` is unset):

```bash
python exporter.py --url http://192.168.2.1 --username admin --host-label gw1 --encryption-method SHA512
```

Or using environment variables:

```bash
export SAGEMCOM_URL="http://192.168.2.1"
export SAGEMCOM_USERNAME="admin"
export SAGEMCOM_PASSWORD="your-router-password"
export SAGEMCOM_ENCRYPTION_METHOD="SHA512"
export SAGEMCOM_HOST_LABEL="gw1"
python exporter.py
```

Verify metrics:

```bash
curl -s http://localhost:9780/metrics | grep "sagemcom_"
```
