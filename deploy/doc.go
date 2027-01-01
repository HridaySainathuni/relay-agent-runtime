// Package deploy holds the tests that pin the Docker Compose
// cluster wiring (docker-compose.yml, Dockerfile,
// deploy/validate-compose.sh) to the coordinator's flags, so a port,
// peer, volume, or environment drift fails CI instead of the first
// person who runs the cluster. The compose files themselves live at
// the repo root, where docker compose expects them.
package deploy
