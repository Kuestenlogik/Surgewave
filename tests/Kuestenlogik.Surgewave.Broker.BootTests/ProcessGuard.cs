using System.ComponentModel;
using System.Diagnostics;
using System.Runtime.InteropServices;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// Ends a process with the test host that started it, however the host ends (#359): a host that is killed runs no
/// teardown, and a broker it left behind held its ports and its assemblies, so the next build failed.
/// </summary>
/// <remarks>
/// On Windows the process is put into a job that ends with its last handle, which the system closes with the host.
/// Elsewhere a shell waits on a pipe whose other end the host holds: it ends the process once the pipe is closed,
/// which the system does with the host as well.
/// </remarks>
internal sealed class ProcessGuard : IDisposable
{
    private readonly Process _process;
    private readonly Process? _shell;
    private nint _job;

    private ProcessGuard(Process process, Process? shell, nint job) => (_process, _shell, _job) = (process, shell, job);

    /// <summary>Guards <paramref name="process"/>, which is running, until the guard is disposed.</summary>
    public static ProcessGuard Over(Process process) =>
        RuntimeInformation.IsOSPlatform(OSPlatform.Windows)
            ? new ProcessGuard(process, null, JobWith(process))
            : new ProcessGuard(process, ShellOver(process), 0);

    /// <summary>What the system does when the host is gone: closes the host's end of the guard.</summary>
    internal void CloseAsTheSystemDoes()
    {
        _shell?.StandardInput.Close();
        CloseJob();
    }

    /// <summary>Ends the guard, and the process if it is still running.</summary>
    public void Dispose()
    {
        if (_shell is not null)
        {
            try
            {
                // A line says that the process has ended: its id may be another one's by now.
                if (_process.HasExited)
                    _shell.StandardInput.WriteLine();
                _shell.StandardInput.Close();
                _shell.WaitForExit(5_000);
            }
            catch (Exception e) when (e is IOException or ObjectDisposedException) { /* the shell is gone already */ }
            _shell.Dispose();
        }
        CloseJob();
    }

    private static Process ShellOver(Process process)
    {
        var info = new ProcessStartInfo("/bin/sh") { UseShellExecute = false, RedirectStandardInput = true };
        info.ArgumentList.Add("-c");
        info.ArgumentList.Add($"trap '' INT TERM HUP; read -r _ || kill -9 {process.Id} 2>/dev/null");
        return Process.Start(info)!;
    }

    private void CloseJob()
    {
        var job = Interlocked.Exchange(ref _job, 0);
        if (job != 0)
            NativeMethods.CloseHandle(job);
    }

    private static nint JobWith(Process process)
    {
        var job = NativeMethods.CreateJobObjectW(0, null);
        if (job == 0)
            throw new Win32Exception(Marshal.GetLastPInvokeError());

        var limits = new ExtendedLimits { Basic = { LimitFlags = NativeMethods.KillOnJobClose } };
        if (!NativeMethods.SetInformationJobObject(job, NativeMethods.ExtendedLimitInformation, ref limits, Marshal.SizeOf<ExtendedLimits>())
            || !NativeMethods.AssignProcessToJobObject(job, process.Handle))
        {
            var error = Marshal.GetLastPInvokeError();
            NativeMethods.CloseHandle(job);
            // One that has ended by itself needs no guard.
            return process.HasExited ? 0 : throw new Win32Exception(error);
        }
        return job;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct BasicLimits
    {
        public long PerProcessUserTimeLimit;
        public long PerJobUserTimeLimit;
        public uint LimitFlags;
        public nuint MinimumWorkingSetSize;
        public nuint MaximumWorkingSetSize;
        public uint ActiveProcessLimit;
        public nuint Affinity;
        public uint PriorityClass;
        public uint SchedulingClass;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct ExtendedLimits
    {
        public BasicLimits Basic;
        public ulong ReadOperationCount;
        public ulong WriteOperationCount;
        public ulong OtherOperationCount;
        public ulong ReadTransferCount;
        public ulong WriteTransferCount;
        public ulong OtherTransferCount;
        public nuint ProcessMemoryLimit;
        public nuint JobMemoryLimit;
        public nuint PeakProcessMemoryUsed;
        public nuint PeakJobMemoryUsed;
    }

    private static class NativeMethods
    {
        public const uint KillOnJobClose = 0x2000;
        public const int ExtendedLimitInformation = 9;

        [DllImport("kernel32.dll", SetLastError = true, CharSet = CharSet.Unicode, ExactSpelling = true)]
        [DefaultDllImportSearchPaths(DllImportSearchPath.System32)]
        public static extern nint CreateJobObjectW(nint attributes, string? name);

        [DllImport("kernel32.dll", SetLastError = true, ExactSpelling = true)]
        [DefaultDllImportSearchPaths(DllImportSearchPath.System32)]
        [return: MarshalAs(UnmanagedType.Bool)]
        public static extern bool SetInformationJobObject(nint job, int infoClass, ref ExtendedLimits info, int length);

        [DllImport("kernel32.dll", SetLastError = true, ExactSpelling = true)]
        [DefaultDllImportSearchPaths(DllImportSearchPath.System32)]
        [return: MarshalAs(UnmanagedType.Bool)]
        public static extern bool AssignProcessToJobObject(nint job, nint process);

        [DllImport("kernel32.dll", SetLastError = true, ExactSpelling = true)]
        [DefaultDllImportSearchPaths(DllImportSearchPath.System32)]
        [return: MarshalAs(UnmanagedType.Bool)]
        public static extern bool CloseHandle(nint handle);
    }
}
