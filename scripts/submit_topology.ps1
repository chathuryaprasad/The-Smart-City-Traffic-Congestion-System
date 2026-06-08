Param(
  [string]$TopologyYaml = "/opt/storm/topology/traffic-topology.yaml"
)

# Submits the Storm topology (Flux YAML) to the Storm cluster in Docker Compose.
# Run from the project root:
#   powershell -ExecutionPolicy Bypass -File .\scripts\submit_topology.ps1

$ErrorActionPreference = "Stop"

Write-Host "Submitting topology using Flux YAML: $TopologyYaml"

# The Flux runner jar is built into the Storm image during docker build.
$cmd = "storm jar /opt/storm/flux/storm-flux-runner.jar org.apache.storm.flux.Flux --remote $TopologyYaml"

docker compose exec storm-nimbus bash -lc $cmd
