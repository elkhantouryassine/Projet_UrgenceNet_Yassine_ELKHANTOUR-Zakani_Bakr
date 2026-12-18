param([string]$Done)
. "$PSScriptRoot\common.ps1" -Title "Windows PowerShell - spark-shell (GraphX)" -Cols 150 -Lines 56
Clear-Host
Show-Run 'docker compose exec jupyter sh /graphx/run_graphx.sh'
Set-Content $Done ok
