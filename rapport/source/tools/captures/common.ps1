param([string]$Title, [int]$Cols, [int]$Lines)
$Host.UI.RawUI.WindowTitle = $Title
cmd /c "mode con cols=$Cols lines=$Lines" | Out-Null
Set-Location C:\Users\Lenovo\Desktop\UrgenceNet_Projet
function Show-Run([string]$cmd) { Write-Host -NoNewline "PS $((Get-Location).Path)> "; Write-Host $cmd; Invoke-Expression $cmd; Write-Host "" }
