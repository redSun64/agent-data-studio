param([switch]$WithWebDist, [string]$Remote = "root@vm-host")
$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$remote = $Remote
$tmp = Join-Path $env:TEMP "ads-sync.tar.gz"
$excludes = @("--exclude=.git","--exclude=web/node_modules","--exclude=node_modules","--exclude=web/dist","--exclude=web/tsconfig.tsbuildinfo","--exclude=web/.vite","--exclude=*.db","--exclude=*.duckdb","--exclude=*.parquet")
if (-not $WithWebDist) { $excludes += "--exclude=web/dist" } else { $excludes = $excludes | Where-Object { $_ -ne "--exclude=web/dist" } }
Push-Location $root
tar -czf $tmp @excludes .
Pop-Location
scp $tmp "${remote}:/root/ads-sync.tar.gz"
ssh $remote "mkdir -p /root/agent-data-studio && tar -xzf /root/ads-sync.tar.gz -C /root/agent-data-studio && rm -f /root/ads-sync.tar.gz"
Remove-Item $tmp
Write-Host "synced to /root/agent-data-studio"
