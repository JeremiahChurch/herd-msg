param([string]$Config, [switch]$Snapshot)
$ErrorActionPreference = 'Stop'

# Inspect only the operating-system variables Desktop forwards to binary servers.
# Never serialize the complete process environment.
Add-Type -TypeDefinition @'
using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using System.Text;
using System.IO;
using System.Threading.Tasks;
public static class DesktopLaunch {
 [StructLayout(LayoutKind.Sequential)] struct Basic { public IntPtr Reserved, Peb, R2, R3, Id, R4; }
 [DllImport("kernel32.dll")] static extern IntPtr OpenProcess(int access, bool inherit, int id);
 [DllImport("kernel32.dll")] static extern bool CloseHandle(IntPtr handle);
 [DllImport("kernel32.dll")] static extern bool ReadProcessMemory(IntPtr h, IntPtr address, byte[] bytes, int size, out IntPtr count);
 [DllImport("ntdll.dll")] static extern int NtQueryInformationProcess(IntPtr h, int type, out Basic basic, int size, out int count);
 static byte[] Read(IntPtr h, long address, int size) {
  var b=new byte[size];IntPtr count;
  if(!ReadProcessMemory(h,new IntPtr(address),b,size,out count) || count.ToInt64()!=size) throw new Exception("Cannot inspect Desktop launch context");
  return b;
 }
 public static Dictionary<string,string> Environment(int id, string[] names) {
  var result=new Dictionary<string,string>(StringComparer.OrdinalIgnoreCase);
  var allowed=new HashSet<string>(names,StringComparer.OrdinalIgnoreCase);
  var h=OpenProcess(0x410,false,id);if(h==IntPtr.Zero) throw new Exception("Cannot open Desktop process for reading");
  try {
   Basic basic;int length;
   if(NtQueryInformationProcess(h,0,out basic,Marshal.SizeOf(typeof(Basic)),out length)!=0) throw new Exception("Cannot inspect Desktop process parameters");
   long parameters=BitConverter.ToInt64(Read(h,basic.Peb.ToInt64()+0x20,8),0);
   long address=BitConverter.ToInt64(Read(h,parameters+0x80,8),0);
   var line=new StringBuilder();
   for(int offset=0;offset<1048576;offset+=2) {
    char c=(char)BitConverter.ToUInt16(Read(h,address+offset,2),0);
    if(c!='\0') { line.Append(c);continue; }
    if(line.Length==0) return result;
    string entry=line.ToString();line.Clear();int at=entry.IndexOf('=');
    if(at>0 && allowed.Contains(entry.Substring(0,at))) result[entry.Substring(0,at)]=entry.Substring(at+1);
   }
   throw new Exception("Desktop environment exceeds bounded inspection size");
  } finally { CloseHandle(h); }
 }
 public static string Quote(string argument) {
  return "\""+System.Text.RegularExpressions.Regex.Replace(
   System.Text.RegularExpressions.Regex.Replace(argument,@"(\\*)""", "$1$1\\\""),@"(\\+)$", "$1$1")+"\"";
 }
 public static async Task Relay(Stream source, Stream target) {
  var buffer=new byte[4096];int count;
  while((count=await source.ReadAsync(buffer,0,buffer.Length).ConfigureAwait(false))>0) {
   await target.WriteAsync(buffer,0,count).ConfigureAwait(false);
   await target.FlushAsync().ConfigureAwait(false);
  }
 }
}
'@

if ($Snapshot) {
 $main = Get-CimInstance Win32_Process -Filter "Name='claude.exe'" | Where-Object { $_.CommandLine -notmatch '--type=' } | Select-Object -First 1
 if (-not $main) { throw 'Claude Desktop main process is unavailable' }
 $names = 'PATH.APPDATA.COMSPEC.HOMEDRIVE.HOMEPATH.LOCALAPPDATA.PATHEXT.PROCESSOR_ARCHITECTURE.PROGRAMDATA.PROGRAMFILES.PROGRAMFILES(X86).PROGRAMW6432.SYSTEMDRIVE.SYSTEMROOT.TEMP.TMP.USERNAME.USERPROFILE.WINDIR.ALLUSERSPROFILE.CommonProgramFiles.CommonProgramFiles(x86).CommonProgramW6432.PUBLIC.COMPUTERNAME.OS.NUMBER_OF_PROCESSORS.PROCESSOR_IDENTIFIER.PROCESSOR_LEVEL.PROCESSOR_REVISION'.Split('.')
 $envMap = [DesktopLaunch]::Environment($main.ProcessId, $names)
 # The installed MSIX launch implementation selects the Windows System32 folder.
 @{ process_id=$main.ProcessId; executable=$main.ExecutablePath; cwd=($envMap['SystemRoot']+'\System32'); env=$envMap } | ConvertTo-Json -Depth 5 -Compress
 exit 0
}

$launch = Get-Content -Raw -LiteralPath $Config | ConvertFrom-Json
$start = New-Object System.Diagnostics.ProcessStartInfo
$start.FileName = $launch.command
$start.Arguments = (($launch.args | ForEach-Object { [DesktopLaunch]::Quote($_) }) -join ' ')
$start.WorkingDirectory = $launch.cwd
$start.UseShellExecute = $false
$start.CreateNoWindow = $true
$start.RedirectStandardInput = $true
$start.RedirectStandardOutput = $true
$start.RedirectStandardError = $true
$start.EnvironmentVariables.Clear()
foreach ($property in $launch.env.PSObject.Properties) { $start.EnvironmentVariables[$property.Name] = $property.Value }
$child = New-Object System.Diagnostics.Process
$child.StartInfo = $start
if (-not $child.Start()) { throw 'Receiver launch failed' }
$outgoing = [DesktopLaunch]::Relay($child.StandardOutput.BaseStream, [Console]::OpenStandardOutput())
$errors = [DesktopLaunch]::Relay($child.StandardError.BaseStream, [Console]::OpenStandardError())
$incoming = [DesktopLaunch]::Relay([Console]::OpenStandardInput(), $child.StandardInput.BaseStream)
$deadline = [DateTime]::UtcNow.AddSeconds(90)
while (-not $child.HasExited -and -not $incoming.IsCompleted -and [DateTime]::UtcNow -lt $deadline) { Start-Sleep -Milliseconds 50 }
if ([DateTime]::UtcNow -ge $deadline) { $child.Kill(); throw 'Receiver launch check exceeded 90 seconds' }
if ($incoming.IsCompleted) { $child.StandardInput.Close() }
if (-not $child.WaitForExit(25000)) { $child.Kill(); throw 'Receiver did not stop after input closed' }
[void]$outgoing.GetAwaiter().GetResult()
[void]$errors.GetAwaiter().GetResult()
exit $child.ExitCode
