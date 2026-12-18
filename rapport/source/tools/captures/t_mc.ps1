param([string]$Done)
. "$PSScriptRoot\common.ps1" -Title "Windows PowerShell - MinIO" -Cols 92 -Lines 26
Clear-Host
Show-Run 'docker compose exec minio mc ls local/lake/gold/graph_analysis/'
Set-Content $Done ok
