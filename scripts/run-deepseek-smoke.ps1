# Load local .env.local secrets and run live DeepSeek smoke test (never hardcodes API keys)
$ErrorActionPreference = "Stop"
$envFile = Join-Path $PSScriptRoot "..\.env.local"
if (-not (Test-Path $envFile)) {
    throw "Missing .env.local. Copy .env.example to .env.local and fill in AEGIS_LLM_API_KEY."
}
Get-Content $envFile | ForEach-Object {
    if ($_ -match '^\s*([^#][^=]+)=(.*)$') {
        [Environment]::SetEnvironmentVariable($matches[1].Trim(), $matches[2].Trim(), "Process")
    }
}
$env:JAVA_HOME = "D:\work_software\Java\jdk-21"
$env:AEGIS_LIVE_DEEPSEEK = "true"
Set-Location (Join-Path $PSScriptRoot "..")
& "D:\work_software\JetBrains\IntelliJ IDEA Community Edition 2025.2.5\plugins\maven\lib\maven3\bin\mvn.cmd" -pl aegis-runtime -am "-Dtest=DeepSeekLiveSmokeTest" "-Dsurefire.failIfNoSpecifiedTests=false" test
