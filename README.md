# Aventador Kafka Multiplayer Simulator

A browser-based Aventador SVJ driving simulator with multiplayer sessions coordinated through Kafka.

## Requirements

- Docker Desktop or Docker Engine with the Docker Compose plugin
- Network access to pull the Docker images

## Start the game

From the repository directory, start the services:

```bash
docker compose pull
docker compose up -d
docker compose ps
```

Open [http://localhost:3000](http://localhost:3000). Enter a driver name and match ID, then select **Join Match**. Players using the same match ID join the same session.

Check the application health endpoint and logs with:

```bash
curl http://localhost:3000/health
docker compose logs -f app
```

Stop the services with:

```bash
docker compose down
```

This preserves Kafka and ZooKeeper data in named volumes. `docker compose down -v` also deletes those volumes and their data.

## Host the game remotely

Run the Compose stack on a server with Docker Compose installed. The app and Kafka already communicate over Compose's private network; players connect to the app, not directly to Kafka.

1. Start the stack with `docker compose pull && docker compose up -d`.
2. Allow inbound TCP traffic to port `3000` in the server firewall or cloud firewall. If the server is behind a router, forward that port to the server.
3. Give players the server's reachable address, for example `http://game.example.com:3000` or `http://<server-public-ip>:3000`.

For production, put the app behind a reverse proxy with HTTPS and WebSocket support, and expose only ports `80` and `443` publicly. The game uses a WebSocket endpoint at `/ws`; the proxy must forward WebSocket upgrade requests to the app on port `8080` (or to the host's port `3000` mapping).

### Kafka network and security

Remote players do **not** need direct Kafka access. The app connects to Kafka internally at `broker:29092`. The Compose file also publishes Kafka on host port `9092`, ZooKeeper on `2181`, Schema Registry on `8081`, and Control Center on `9021`; restrict these ports with the host firewall and do not expose them to the public internet.

Kafka is configured with plaintext listeners and no authentication. If external Kafka clients need to connect, set `KAFKA_EXTERNAL_HOST` in `.env` to an address those clients can resolve and reach, then recreate the broker:

```bash
docker compose up -d --force-recreate broker
```

Do not expose that listener publicly without first configuring Kafka authentication and TLS. `KAFKA_EXTERNAL_HOST` is for external Kafka clients; it does not change how the game app connects to Kafka.

## Service endpoints

| Service | Local address | Purpose |
| --- | --- | --- |
| Game | `http://localhost:3000` | Browser game and health endpoint |
| Kafka | `localhost:9092` | External Kafka listener; keep private |
| Schema Registry | `http://localhost:8081` | Schema Registry REST API |
| Control Center | `http://localhost:9021` | Kafka administration UI |
| ZooKeeper | `localhost:2181` | Kafka coordination; keep private |
