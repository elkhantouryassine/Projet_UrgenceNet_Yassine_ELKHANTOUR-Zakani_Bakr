param([string]$Script, [string]$Out, [int]$TimeoutSec = 600, [int]$Every = 2, [switch]$Frames)
Add-Type @"
using System; using System.Runtime.InteropServices;
public class W { [DllImport("user32.dll")] public static extern bool GetWindowRect(IntPtr h, out RECT r);
 [DllImport("user32.dll")] public static extern bool PrintWindow(IntPtr h, IntPtr dc, uint f);
 [DllImport("user32.dll")] public static extern bool SetProcessDPIAware();
 public struct RECT { public int L, T, R, B; } }
"@
Add-Type -AssemblyName System.Drawing
[W]::SetProcessDPIAware() | Out-Null
$done = "$Out.done"; if (Test-Path $done) { Remove-Item $done }
$p = Start-Process conhost.exe -ArgumentList "powershell.exe -NoProfile -ExecutionPolicy Bypass -NoExit -File `"$Script`" -Done `"$done`"" -PassThru
$t = 0; $child = $null; $k = 0
function Snap($path) {
  $r = New-Object W+RECT; [W]::GetWindowRect($script:h, [ref]$r) | Out-Null
  $w = $r.R - $r.L; $hh = $r.B - $r.T
  $bmp = New-Object Drawing.Bitmap $w, $hh; $g = [Drawing.Graphics]::FromImage($bmp)
  $dc = $g.GetHdc(); [W]::PrintWindow($script:h, $dc, 2) | Out-Null; $g.ReleaseHdc($dc)
  $bmp.Save($path, [Drawing.Imaging.ImageFormat]::Png); $g.Dispose(); $bmp.Dispose()
}
while (-not (Test-Path $done) -and $t -lt $TimeoutSec) {
  Start-Sleep $Every; $t += $Every
  if (-not $child) { $child = Get-CimInstance Win32_Process -Filter "ParentProcessId=$($p.Id)" | Select-Object -First 1 }
  if ($child -and -not $script:h) { $script:h = (Get-Process -Id $child.ProcessId).MainWindowHandle }
  if ($Frames -and $script:h) { $k++; Snap(("{0}.f{1:D3}.png" -f $Out, $k)) }
}
Start-Sleep 2
"pid=$($p.Id) hwnd=$script:h waited=$t frames=$k"
Snap($Out); "saved $Out"
Stop-Process -Id $child.ProcessId; Stop-Process -Id $p.Id -ErrorAction SilentlyContinue
