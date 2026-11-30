# Load .env values into this PowerShell session.  Usage:  . .\load_env.ps1
Get-Content "$PSScriptRoot\.env" | ForEach-Object {
    if ($_ -match '^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*?)\s*$') {
        Set-Item -Path "env:$($Matches[1])" -Value $Matches[2]
    }
}
Write-Host "Loaded .env into this terminal"
