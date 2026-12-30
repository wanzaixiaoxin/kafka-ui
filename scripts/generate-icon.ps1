# Generates assets/icon.ico (16..256 multi-size PNG-compressed ICO) and assets/icon.png (256px).
# Motif: three parallel queue lanes streaming forward into a single flow arrow (message queue / stream).
$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName System.Drawing

$root = Split-Path -Parent $PSScriptRoot
$assetsDir = Join-Path $root 'assets'
New-Item -ItemType Directory -Force -Path $assetsDir | Out-Null

function New-RoundRectPath($x, $y, $w, $h, $r) {
  $p = New-Object System.Drawing.Drawing2D.GraphicsPath
  $d = $r * 2
  if ($r -le 0) {
    $p.AddRectangle([System.Drawing.RectangleF]::new($x, $y, $w, $h))
    return $p
  }
  $p.AddArc($x, $y, $d, $d, 180, 90)
  $p.AddArc(($x + $w - $d), $y, $d, $d, 270, 90)
  $p.AddArc(($x + $w - $d), ($y + $h - $d), $d, $d, 0, 90)
  $p.AddArc($x, ($y + $h - $d), $d, $d, 90, 90)
  $p.CloseFigure()
  return $p
}

# Render master at 1024x1024 supersampled canvas
$master = New-Object System.Drawing.Bitmap 1024, 1024, ([System.Drawing.Imaging.PixelFormat]::Format32bppArgb)
$g = [System.Drawing.Graphics]::FromImage($master)
$g.SmoothingMode = [System.Drawing.Drawing2D.SmoothingMode]::AntiAlias
$g.PixelOffsetMode = [System.Drawing.Drawing2D.PixelOffsetMode]::HighQuality
$g.InterpolationMode = [System.Drawing.Drawing2D.InterpolationMode]::HighQualityBicubic
$g.Clear([System.Drawing.Color]::Transparent)

$rect = New-Object System.Drawing.Rectangle(0, 0, 1024, 1024)
$bgBrush = New-Object System.Drawing.Drawing2D.LinearGradientBrush $rect, ([System.Drawing.Color]::FromArgb(255, 30, 45, 66)), ([System.Drawing.Color]::FromArgb(255, 15, 23, 42)), 45
$bgPath = New-RoundRectPath 16 16 992 992 228
$g.FillPath($bgBrush, $bgPath)
$bgBrush.Dispose(); $bgPath.Dispose()

$whiteBrush = New-Object System.Drawing.SolidBrush ([System.Drawing.Color]::FromArgb(255, 248, 250, 252))
$blueBrush = New-Object System.Drawing.SolidBrush ([System.Drawing.Color]::FromArgb(255, 56, 189, 248))

$topBar = New-RoundRectPath 256 (322 - 44) 316 88 44
$botBar = New-RoundRectPath 208 (702 - 44) 316 88 44
$g.FillPath($whiteBrush, $topBar)
$g.FillPath($whiteBrush, $botBar)
$topBar.Dispose(); $botBar.Dispose(); $whiteBrush.Dispose()

$arrowPts = [System.Drawing.PointF[]]@(
  [System.Drawing.PointF]::new(228, 468),
  [System.Drawing.PointF]::new(604, 468),
  [System.Drawing.PointF]::new(604, 356),
  [System.Drawing.PointF]::new(816, 512),
  [System.Drawing.PointF]::new(604, 668),
  [System.Drawing.PointF]::new(604, 556),
  [System.Drawing.PointF]::new(228, 556)
)
$pen = New-Object System.Drawing.Pen $blueBrush.Color, 40
$pen.LineJoin = [System.Drawing.Drawing2D.LineJoin]::Round
$closedPts = $arrowPts + $arrowPts[0]
$g.DrawLines($pen, $closedPts)
$arrowPath = New-Object System.Drawing.Drawing2D.GraphicsPath
$arrowPath.AddPolygon($arrowPts)
$g.FillPath($blueBrush, $arrowPath)
$pen.Dispose(); $arrowPath.Dispose(); $blueBrush.Dispose(); $g.Dispose()

$sizes = @(16, 24, 32, 48, 64, 128, 256)
$pngFrames = New-Object System.Collections.Generic.List[byte[]]
foreach ($s in $sizes) {
  $bmp = New-Object System.Drawing.Bitmap $s, $s, ([System.Drawing.Imaging.PixelFormat]::Format32bppArgb)
  $bg = [System.Drawing.Graphics]::FromImage($bmp)
  $bg.SmoothingMode = [System.Drawing.Drawing2D.SmoothingMode]::HighQuality
  $bg.InterpolationMode = [System.Drawing.Drawing2D.InterpolationMode]::HighQualityBicubic
  $bg.PixelOffsetMode = [System.Drawing.Drawing2D.PixelOffsetMode]::HighQuality
  $bg.DrawImage($master, 0, 0, $s, $s)
  $bg.Dispose()
  if ($s -eq 256) {
    $bmp.Save((Join-Path $assetsDir 'icon.png'), [System.Drawing.Imaging.ImageFormat]::Png)
  }
  $ms = New-Object System.IO.MemoryStream
  $bmp.Save($ms, [System.Drawing.Imaging.ImageFormat]::Png)
  $pngFrames.Add($ms.ToArray())
  $ms.Dispose(); $bmp.Dispose()
}
$master.Dispose()

$icoPath = Join-Path $assetsDir 'icon.ico'
$fs = [System.IO.File]::Open($icoPath, [System.IO.FileMode]::Create)
$bw = New-Object System.IO.BinaryWriter $fs
$bw.Write([UInt16]0)
$bw.Write([UInt16]1)
$bw.Write([UInt16]$sizes.Count)
$offset = 6 + 16 * $sizes.Count
for ($i = 0; $i -lt $sizes.Count; $i++) {
  $s = $sizes[$i]
  $dimByte = if ($s -ge 256) { 0 } else { $s }
  $bw.Write([byte]$dimByte)
  $bw.Write([byte]$dimByte)
  $bw.Write([byte]0)
  $bw.Write([byte]0)
  $bw.Write([UInt16]1)
  $bw.Write([UInt16]32)
  $bw.Write([UInt32]$pngFrames[$i].Length)
  $bw.Write([UInt32]$offset)
  $offset += $pngFrames[$i].Length
}
foreach ($frame in $pngFrames) {
  $bw.Write($frame)
}
$bw.Flush()
$bw.Close(); $fs.Close()
Write-Output "Wrote $icoPath and icon.png"
