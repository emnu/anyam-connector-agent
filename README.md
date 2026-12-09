# Anyam Connector Agent (`anyam-connector-agent`)

Lightweight outbound WebSocket tunnel agent for **Anyam Private Gateways**. Run this inside a private network or VPC so Anyam apps can reach internal databases or APIs without opening inbound firewall ports.

## Build

```bash
go build -o bin/anyam-connector-agent .
```

Cross-compile for Linux / Windows:
```bash
GOOS=linux GOARCH=amd64 go build -o anyam-connector-agent-linux .
GOOS=windows GOARCH=amd64 go build -o anyam-connector-agent.exe .
```

## Run

```bash
./bin/anyam-connector-agent \
  --server "ws://dev.anyam.localhost/_tunnel" \
  --token "anyam_gw_..."
```
