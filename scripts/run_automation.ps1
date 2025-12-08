$ErrorActionPreference = "Stop"

# Repo root = this script's parent directory
$repo = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $repo

$artifacts = Join-Path $repo "artifacts\test-results"

# Clean previous automation outputs
if (Test-Path $artifacts) {
    Remove-Item $artifacts -Recurse -Force
}
New-Item -ItemType Directory -Force -Path $artifacts | Out-Null

if (-not (Get-Command pytest -ErrorAction SilentlyContinue)) {
    Write-Error "pytest not installed. Install dev deps: pip install -r dev-requirements.txt"
}

# Run tests; pipe output to a log that remains if failures occur.
pytest tests --junitxml "$artifacts\junit.xml" 2>&1 | Tee-Object "$artifacts\pytest.log"
$exitCode = $LASTEXITCODE

if ($exitCode -ne 0) {
    Write-Warning "Automation failed. See $artifacts for logs."
    exit $exitCode
}

# Optionally delete transient compiled files under tests if desired
Get-ChildItem -Path tests -Filter '__pycache__' -Recurse -ErrorAction SilentlyContinue | Remove-Item -Recurse -Force
