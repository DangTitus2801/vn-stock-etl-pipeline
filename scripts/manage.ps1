param(
    [Parameter(Position = 0)]
    [ValidateSet("check", "test", "test-int", "up", "up-bi", "down", "ps")]
    [string]$Task = "check"
)

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $PSScriptRoot
Push-Location $RepoRoot

try {
    switch ($Task) {
        "check"    { uv run poe check }
        "test"     { uv run poe test }
        "test-int" { uv run poe test-int }
        "up"       { docker compose up -d --build }
        "up-bi"    { docker compose --profile bi up -d --build }
        "down"     { docker compose --profile bi down }
        "ps"       { docker compose --profile bi ps }
    }
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}
finally {
    Pop-Location
}
