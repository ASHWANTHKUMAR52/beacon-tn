$WshShell = New-Object -comObject WScript.Shell
$DesktopPath = [Environment]::GetFolderPath("Desktop")
$Shortcut = $WshShell.CreateShortcut("$DesktopPath\Hazard Monitor.lnk")
$Shortcut.TargetPath = "c:\Users\ashwa\OneDrive\Documents\hazard_monitor\Tamil Nadu Hazard Monitor.vbs"
$Shortcut.WorkingDirectory = "c:\Users\ashwa\OneDrive\Documents\hazard_monitor"
$Shortcut.IconLocation = "%SystemRoot%\System32\SHELL32.dll, 27"
$Shortcut.Save()
