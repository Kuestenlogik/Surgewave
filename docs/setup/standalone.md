# Standalone Broker Setup

Run Surgewave as a standalone broker for development or single-node production.

## Prerequisites

- .NET 10 SDK
- Git

## Installation

### From Source

```bash
# Clone repository
git clone https://github.com/Kuestenlogik/Surgewave.git
cd Surgewave

# Build
dotnet build -c Release

# Run broker
cd src/Kuestenlogik.Surgewave.Broker.App
dotnet run -c Release
```

### Build CLI Tool

```bash
# Build and publish CLI
cd src/Kuestenlogik.Surgewave.Tool
dotnet publish -c Release -o ~/.surgewave/bin

# Add to PATH
export PATH="$PATH:~/.surgewave/bin"

# Verify installation
surgewave --version
```

## Configuration

Create or modify `appsettings.json`:

```json
{
  "Surgewave": {
    "BrokerId": 1,
    "Host": "0.0.0.0",
    "Port": 9092,
    "GrpcPort": 9093,
    "DataDirectory": "./data",
    "LogDirectory": "./logs",
    "StorageMode": "File",
    "AutoCreateTopics": true,
    "DefaultNumPartitions": 3,
    "DefaultReplicationFactor": 1
  }
}
```

## Running as a Service

### Linux package

```bash
sudo apt install ./surgewave_<version>_amd64.deb     # Debian, Ubuntu
sudo dnf install ./surgewave-<version>.x86_64.rpm    # Fedora, RHEL
sudo systemctl start surgewave-broker
curl http://localhost:9093/health/ready
```

| Path | What |
|---|---|
| `/etc/surgewave/appsettings.json` | The configuration the broker reads. An upgrade keeps your changes. |
| `/var/lib/surgewave/data` | Topics, offsets and cluster metadata |
| `/opt/surgewave` | The binaries of broker, CLI and Control UI |

The packages listen on this machine only. To take clients from elsewhere, set `Surgewave:BindAddress` to `0.0.0.0` (or
one address), `Surgewave:Host` to the name the clients reach the broker under, and the URLs under `Kestrel:Endpoints`
from `localhost` to `*`; then turn on [authentication and TLS](../security/index.md) and restart the service. The Control UI is a
service of its own: `sudo systemctl enable --now surgewave-control` serves it on port 5050 of every interface.

### Windows package

```powershell
msiexec /i surgewave-<version>-win-x64.msi /qn
Invoke-RestMethod http://localhost:9093/health/ready
```

The installer registers and starts the service `SurgewaveBroker`. Its configuration is
`C:\Program Files\Surgewave\broker\appsettings.json`, its data `C:\Program Files\Surgewave\data`; an upgrade keeps both. The
same defaults apply as on Linux.

### Your own systemd unit

For a broker published to `/opt/surgewave/broker`, with its `appsettings.json` in `/etc/surgewave`:

```ini
# /etc/systemd/system/surgewave-broker.service
[Unit]
Description=Surgewave Broker
After=network-online.target
Wants=network-online.target

[Service]
Type=exec
User=surgewave
Environment=DOTNET_CONTENTROOT=/etc/surgewave
WorkingDirectory=/var/lib/surgewave
ExecStart=/opt/surgewave/broker/surgewave-broker
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
```

The broker reads the `appsettings.json` of its content root, which is the working directory unless
`DOTNET_CONTENTROOT` names another. Relative paths in it, such as `./data`, go by the working directory. A broker that finds
none runs on the defaults, with REST on `http://localhost:5000` instead of the configured endpoint.

```bash
sudo systemctl enable --now surgewave-broker
sudo systemctl status surgewave-broker
```

### Your own Windows service

```powershell
sc.exe create SurgewaveBroker binPath= "C:\Surgewave\broker\surgewave-broker.exe" start= auto
sc.exe start SurgewaveBroker
```

As a service the broker reads the `appsettings.json` next to its executable. Use absolute paths in it: the working
directory of a Windows service is `C:\Windows\System32`.

## Verify Installation

```bash
# Check broker health
surgewave health

# List topics (should be empty initially)
surgewave topics list

# Create test topic
surgewave topics create test-topic

# Produce test message
surgewave produce test-topic --value "Hello, Surgewave!"

# Consume test message
surgewave consume test-topic --offset earliest
```

## Environment Variables

Override configuration with environment variables:

```bash
export Surgewave__Port=9092
export Surgewave__DataDirectory=/data/surgewave
export Surgewave__StorageMode=File
```

## Next Steps

- [Configuration Reference](configuration.md) - All configuration options
- [Clustering](../clustering/index.md) - Multi-broker setup
- [Security](../security/index.md) - Enable authentication
