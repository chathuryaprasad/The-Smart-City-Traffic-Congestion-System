param(
  [string]$Topic = "traffic",
  [int]$Partitions = 3
)

$ErrorActionPreference = "Continue"

Write-Host "Ensuring Kafka topic '$Topic' exists with $Partitions partitions..."

$describe = docker exec kafka kafka-topics --bootstrap-server kafka:29092 --describe --topic $Topic 2>&1

if ($describe -match "does not exist" -or -not $describe) {
  Write-Host "Topic does not exist yet; creating..."
  docker exec kafka kafka-topics --bootstrap-server kafka:29092 --create --topic $Topic --partitions $Partitions --replication-factor 1 2>&1 | Out-Host
} else {
  $firstLine = ($describe | Select-Object -First 1)
  $match = [regex]::Match($firstLine, "PartitionCount:\s*(\d+)")
  $current = if ($match.Success) { [int]$match.Groups[1].Value } else { 0 }

  if ($current -gt 0 -and $current -lt $Partitions) {
    Write-Host "Topic exists with $current partitions; altering to $Partitions..."
    docker exec kafka kafka-topics --bootstrap-server kafka:29092 --alter --topic $Topic --partitions $Partitions 2>&1 | Out-Host
  } else {
    Write-Host "Topic exists with $current partitions; no change needed."
  }
}

Write-Host "Topic description:"
docker exec kafka kafka-topics --bootstrap-server kafka:29092 --describe --topic $Topic | Out-Host
