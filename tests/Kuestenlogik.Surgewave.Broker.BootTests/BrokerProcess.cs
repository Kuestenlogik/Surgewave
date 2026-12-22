using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Text;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// The real built broker (<c>surgewave-broker.dll</c>) as a subprocess on free ports and a given data directory.
/// Readiness is the broker's own log line, never a probe.
/// </summary>
internal sealed class BrokerProcess : IAsyncDisposable
{
    // Emitted AFTER all IBrokerPlugin activation completes — so a plugin crashing while it is configured never
    // reaches it, which is exactly what makes it the crash guard — and once the broker has caught up with its
    // metadata log and bound the client listener (#250): a client that connects on this line is answered from the
    // metadata the broker had before it restarted. The embedded Connect worker is not part of it (#268); see
    // ConnectStartedLine.
    public const string ReadyLine = "Surgewave broker ready to accept connections";

    // The cluster controller's word that the metadata log is applied and acted on; precedes ReadyLine.
    public const string CaughtUpLine = "has caught up with the metadata log";

    // The host's word, at the start of the wait, that it has not caught up yet and lets no client in until it has
    // (#250): what a broker says that waits for a quorum, and all it says about it until the quorum is there.
    public const string CatchingUpLine = "Catching up with the metadata log; clients on";

    // The embedded Connect worker's word that it has started, with its pipelines loaded (#268). It starts once the
    // broker accepts clients, beside the ready line and not before it: a test that asks Connect waits for this one.
    public const string ConnectStartedLine = "Pipeline Orchestration framework started";

    // Fires only once app.RunAsync() actually binds Kestrel — also catches a TLS/dev-cert bind failure.
    public const string AppStartedLine = "Application started. Press Ctrl+C to shut down.";

    // How the console logger begins an entry at critical level.
    private const string CriticalLevel = "crit: ";

    private readonly Process _process;
    private readonly StringBuilder _log = new();
    private readonly List<(string Text, TaskCompletionSource Seen)> _awaitedLines = []; // under the lock of _log
    private readonly TaskCompletionSource _ready = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _appStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource<int> _exited = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private readonly TaskCompletionSource _outputRead = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _openStreams = 2; // standard output and standard error
    private ProcessGuard? _guard;
    private int _disposed;

    private BrokerProcess(Process process, BrokerPorts ports)
    {
        _process = process;
        KafkaPort = ports.Kafka;
        RestPort = ports.Grpc;
        SecondEndpointPort = ports.Http3;
        ReplicationPort = ports.Replication;
    }

    /// <summary>The broker's process id.</summary>
    public int ProcessId => _process.Id;

    /// <summary>The port the broker's Kafka listener binds.</summary>
    public int KafkaPort { get; }

    /// <summary>
    /// The port of the broker's <c>Grpc</c> endpoint: the transcoded REST API, <c>/health</c> and <c>/metrics</c>,
    /// over HTTP/1.1 while the broker runs without TLS, as it does unless a test switches TLS on.
    /// </summary>
    public int RestPort { get; }

    /// <summary>
    /// The port of the broker's second endpoint: gRPC over HTTP/2 with prior knowledge without TLS, everything over
    /// HTTPS with it.
    /// </summary>
    public int SecondEndpointPort { get; }

    /// <summary>The port the broker's replication listener binds.</summary>
    public int ReplicationPort { get; }

    /// <summary>Bootstrap servers for a Kafka client.</summary>
    public string BootstrapServers => $"127.0.0.1:{KafkaPort}";

    /// <summary>Everything the broker wrote so far, for assertions and failure messages.</summary>
    public string Log
    {
        get { lock (_log) return _log.ToString(); }
    }

    /// <summary>
    /// Starts the broker on fresh ports with its data in <paramref name="dataDir"/> and waits until it is ready and
    /// Kestrel is bound; see <see cref="WaitUntilReadyAsync"/>.
    /// </summary>
    public static Task<BrokerProcess> StartAsync(string dataDir, CancellationToken cancellationToken, params string[] extraArgs)
        => StartAsync(dataDir, BrokerPorts.Reserve(), cancellationToken, extraArgs);

    /// <summary>
    /// Starts the broker on <paramref name="ports"/> chosen beforehand: a cluster's brokers name each other's ports in
    /// their configuration before any of them starts.
    /// </summary>
    public static async Task<BrokerProcess> StartAsync(string dataDir, BrokerPorts ports, CancellationToken cancellationToken, params string[] extraArgs)
    {
        var broker = Launch(dataDir, ports, extraArgs);
        try
        {
            await broker.WaitUntilReadyAsync(cancellationToken);
            return broker;
        }
        catch
        {
            await broker.DisposeAsync();
            throw;
        }
    }

    /// <summary>
    /// Starts the broker process on <paramref name="ports"/> and returns without waiting for it: a broker of a cluster
    /// is ready only once a majority of the controller voters is up, so the first one is launched, the next one too,
    /// and then <see cref="WaitUntilReadyAsync"/> is awaited on both.
    /// </summary>
    public static BrokerProcess Launch(string dataDir, BrokerPorts ports, params string[] extraArgs)
    {
        var brokerDll = ResolveBrokerDll();
        var (kafkaPort, grpcPort, http3Port, replPort) = (ports.Kafka, ports.Grpc, ports.Http3, ports.Replication);

        var psi = new ProcessStartInfo
        {
            FileName = "dotnet",
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true,
            WorkingDirectory = Path.GetDirectoryName(brokerDll)!,
        };
        psi.Environment["NO_COLOR"] = "1";
        psi.Environment["DOTNET_ENVIRONMENT"] = "Production";
        string[] args =
        [
            brokerDll,
            "--Surgewave:Host=127.0.0.1",
            $"--Surgewave:Port={kafkaPort}",
            $"--Surgewave:GrpcPort={grpcPort}",
            $"--Surgewave:ReplicationPort={replPort}",
            // Its peers, where a test starts a cluster, are on this host too: without this the replication listener
            // binds every interface, which nothing here needs.
            "--Surgewave:ReplicationBindAddress=127.0.0.1",
            // The two HTTP endpoints on this broker's own ports, on loopback. Their scheme and protocols are the
            // shipped ones: Surgewave:GrpcUseTls of appsettings.json is false outside the Development environment,
            // which alone yields cleartext (#276), and a test that wants TLS adds the setting.
            $"--Kestrel:Endpoints:Grpc:Url=http://127.0.0.1:{grpcPort}",
            $"--Kestrel:Endpoints:GrpcHttp3:Url=http://127.0.0.1:{http3Port}",
            $"--Surgewave:DataDirectory={dataDir}",
            $"--Surgewave:LogDirectory={Path.Combine(dataDir, "logs")}",
            "--Surgewave:Kafka:Enabled=true",
            "--Surgewave:DefaultReplicationFactor=1",
            .. extraArgs,
        ];
        foreach (var a in args) psi.ArgumentList.Add(a);

        var broker = new BrokerProcess(new Process { StartInfo = psi, EnableRaisingEvents = true }, ports);
        broker._process.OutputDataReceived += (_, e) => broker.OnLine(e.Data);
        broker._process.ErrorDataReceived += (_, e) => broker.OnLine(e.Data);
        broker._process.Exited += (_, _) => _ = broker.NoteExitAsync();

        try
        {
            Assert.True(broker._process.Start(), "Failed to start the broker process.");
            broker._guard = ProcessGuard.Over(broker._process);
            broker._process.BeginOutputReadLine();
            broker._process.BeginErrorReadLine();
            return broker;
        }
        catch
        {
            broker._guard?.Dispose();
            broker._process.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Waits until the broker is ready and Kestrel is bound. Fails the test if it exits first or does not get there in
    /// time.
    /// </summary>
    public async Task WaitUntilReadyAsync(CancellationToken cancellationToken)
    {
        // Race readiness against an early crash and a hard timeout. An early exit is the
        // failure the boot tests exist to catch (a plugin blew up before the broker was ready).
        var timeout = Task.Delay(TimeSpan.FromSeconds(90), cancellationToken);
        var first = await Task.WhenAny(_ready.Task, _exited.Task, timeout);
        if (first == _exited.Task)
            Assert.Fail($"Broker exited with code {await _exited.Task} before reaching readiness.\n{Dump()}");
        if (first == timeout)
            Assert.Fail($"Broker did not reach '{ReadyLine}' within 90s.\n{Dump()}");

        // Readiness reached; require the host to actually bind Kestrel shortly after.
        await Task.WhenAny(_appStarted.Task, _exited.Task, Task.Delay(TimeSpan.FromSeconds(20), cancellationToken));
        Assert.True(_appStarted.Task.IsCompletedSuccessfully,
            $"Broker reached readiness but Kestrel did not bind ('{AppStartedLine}' never appeared).\n{Dump()}");
    }

    /// <summary>
    /// Waits until the broker has written a line that contains <paramref name="text"/>: at once if it already has.
    /// Fails the test if the broker exits first or does not say it in time.
    /// </summary>
    public async Task WaitForLineAsync(string text, CancellationToken cancellationToken)
    {
        var seen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        lock (_log)
        {
            if (_log.ToString().Contains(text, StringComparison.Ordinal))
                return;
            _awaitedLines.Add((text, seen));
        }

        var timeout = Task.Delay(TimeSpan.FromSeconds(90), cancellationToken);
        var first = await Task.WhenAny(seen.Task, _exited.Task, timeout);
        if (first == _exited.Task)
            Assert.Fail($"Broker exited with code {await _exited.Task} before it said '{text}'.\n{Dump()}");
        if (first == timeout)
            Assert.Fail($"Broker did not say '{text}' within 90s.\n{Dump()}");
    }

    /// <summary>
    /// Waits until the broker process has exited, and gives its exit code. Fails the test if it is still running
    /// after the time a broker is given for everything else.
    /// </summary>
    public async Task<int> WaitForExitAsync(CancellationToken cancellationToken)
    {
        var timeout = Task.Delay(TimeSpan.FromSeconds(90), cancellationToken);
        if (await Task.WhenAny(_exited.Task, timeout) == timeout)
            Assert.Fail($"Broker did not exit within 90s.\n{Dump()}");
        return await _exited.Task;
    }

    /// <summary>Whether the broker has said it is ready.</summary>
    public bool HasReportedReady => _ready.Task.IsCompletedSuccessfully;

    /// <summary>The broker output with a header, for a failure message.</summary>
    public string Dump() => "--- broker output ---\n" + Log;

    // The exit is told once the output has been read to its end (#351): the process is gone before its last lines have
    // come through the pipe, and a test that asks for them right after the exit did not find them. A child of the broker
    // may hold the pipe open, hence the bound.
    private async Task NoteExitAsync()
    {
        var exitCode = _process.ExitCode;
        await Task.WhenAny(_outputRead.Task, Task.Delay(TimeSpan.FromSeconds(10)));
        _exited.TrySetResult(exitCode);
    }

    private void OnLine(string? line)
    {
        if (line is null)
        {
            // The end of one of the two streams.
            if (Interlocked.Decrement(ref _openStreams) == 0)
                _outputRead.TrySetResult();
            return;
        }
        lock (_log)
        {
            _log.AppendLine(line);
            for (var i = _awaitedLines.Count - 1; i >= 0; i--)
            {
                if (!line.Contains(_awaitedLines[i].Text, StringComparison.Ordinal))
                    continue;
                _awaitedLines[i].Seen.TrySetResult();
                _awaitedLines.RemoveAt(i);
            }
        }
        if (line.Contains(ReadyLine, StringComparison.Ordinal)) _ready.TrySetResult();
        if (line.Contains(AppStartedLine, StringComparison.Ordinal)) _appStarted.TrySetResult();
    }

    /// <summary>
    /// Tells the broker to stop as an operator does — SIGTERM, or Ctrl+Break on Windows — and gives its exit code.
    /// </summary>
    /// <remarks>
    /// On Windows a console signal goes to the processes of a console, and the broker has one of its own (it is
    /// started without a window, which is a console all the same). A helper process leaves its console, attaches
    /// itself to the broker's and raises the signal there: the broker's host takes it as it takes one typed by an
    /// operator. Ctrl+Break and not Ctrl+C: a process started by one that ignores Ctrl+C ignores it too, which a
    /// test host started without a console of its own does, and Ctrl+Break cannot be ignored that way. The host
    /// stops on either. The helper ends by the signal it raised, which is not a failure of it. Killing the process,
    /// which <see cref="DisposeAsync"/> does on Windows, runs none of the broker's stop.
    /// </remarks>
    public async Task<int> StopAsync(CancellationToken cancellationToken)
    {
        if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
        {
            const string script =
                "$k = Add-Type -PassThru -Name K -Namespace CtrlC -MemberDefinition '" +
                "[DllImport(\"kernel32.dll\")] public static extern bool FreeConsole();" +
                "[DllImport(\"kernel32.dll\")] public static extern bool AttachConsole(uint pid);" +
                "[DllImport(\"kernel32.dll\")] public static extern bool GenerateConsoleCtrlEvent(uint ctrlEvent, uint group);';" +
                "[void]$k::FreeConsole();" +
                "if (-not $k::AttachConsole({0})) {{ exit 3 }};" +
                "if (-not $k::GenerateConsoleCtrlEvent(1, 0)) {{ exit 4 }};" +
                "exit 0";
            var psi = new ProcessStartInfo("powershell")
            {
                UseShellExecute = false,
                CreateNoWindow = true,
            };
            psi.ArgumentList.Add("-NoProfile");
            psi.ArgumentList.Add("-NonInteractive");
            psi.ArgumentList.Add("-Command");
            psi.ArgumentList.Add(string.Format(System.Globalization.CultureInfo.InvariantCulture, script, _process.Id));
            using var helper = Process.Start(psi)!;
            await helper.WaitForExitAsync(cancellationToken);
            Assert.True(helper.ExitCode is not (3 or 4), $"Could not send Ctrl+Break to the broker: the helper ended with {helper.ExitCode}. {Dump()}");
        }
        else
        {
            using var kill = Process.Start(new ProcessStartInfo("/bin/kill", $"-s TERM {_process.Id}") { UseShellExecute = false })!;
            await kill.WaitForExitAsync(cancellationToken);
        }

        return await WaitForExitAsync(cancellationToken);
    }

    /// <summary>
    /// Ends the broker process without a word to it, as a crash or a pulled plug does: none of its stop runs, and
    /// the cluster has to notice by itself that it is gone.
    /// </summary>
    public async Task KillAsync(CancellationToken cancellationToken)
    {
        _process.Kill(entireProcessTree: true);
        await _process.WaitForExitAsync(cancellationToken);
    }

    /// <summary>Stops the broker: SIGTERM where there is one, the process tree killed on Windows.</summary>
    public async ValueTask DisposeAsync()
    {
        // A test that ends a broker and starts it anew disposes both.
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;
        try
        {
            if (_process.HasExited) return;
            if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
            {
                // CTRL_C to a child console process is unreliable on Windows; kill the tree.
                _process.Kill(entireProcessTree: true);
            }
            else
            {
                // Graceful SIGTERM: the .NET console lifetime runs ApplicationStopping + disposes cleanly.
                using var kill = Process.Start(new ProcessStartInfo("/bin/kill", $"-s TERM {_process.Id}") { UseShellExecute = false });
                kill?.WaitForExit(5_000);
            }
            // 30s cap on a graceful exit; past it the tree is killed, so teardown still terminates the broker.
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            try { await _process.WaitForExitAsync(cts.Token).ConfigureAwait(false); }
            catch (OperationCanceledException) { if (!_process.HasExited) _process.Kill(entireProcessTree: true); }
        }
        catch { /* best-effort teardown; never mask the test's own assertion */ }
        finally
        {
            // A test that fails on an answer of the broker, or on none, says nothing of why the broker went down (#317).
            if (Log.Contains(CriticalLevel, StringComparison.Ordinal))
                TestContext.Current.TestOutputHelper?.WriteLine(Dump());
            _guard?.Dispose();
            _process.Dispose();
        }
    }

    // A port nobody else is handed, from below the range the system gives out by itself (#277).
    internal static int FreeTcpPort() => Kuestenlogik.Surgewave.Testing.TestPorts.Reserve();

    internal static string ResolveBrokerDll()
    {
        var artifacts = FindArtifactsRoot();
        var config = new DirectoryInfo(AppContext.BaseDirectory).Name; // Debug / Release
        var sep = Path.DirectorySeparatorChar;
        // The path below the artifacts root is what says which build a file is of: the checkout's own path may hold
        // any of these words, and a checkout in a directory named "...-tests" then had no broker.
        string Below(string path) => sep + Path.GetRelativePath(artifacts, path);
        var matches = Directory.GetFiles(artifacts, "surgewave-broker.dll", SearchOption.AllDirectories)
            .Where(p => Below(p).Contains($"{sep}bin{sep}", StringComparison.OrdinalIgnoreCase))   // not the obj/ copy
            .Where(p => Below(p).Contains("Kuestenlogik.Surgewave.Broker", StringComparison.OrdinalIgnoreCase))
            .Where(p => !Below(p).Contains("Tests", StringComparison.OrdinalIgnoreCase))
            .Where(p => File.Exists(Path.Combine(Path.GetDirectoryName(p)!, "surgewave-broker.runtimeconfig.json")))
            .OrderByDescending(p => p.Contains($"{sep}{config}{sep}", StringComparison.OrdinalIgnoreCase)) // prefer our config
            .ThenBy(p => p.Length) // the build without a runtime, not one for a runtime in a directory below it
            .ToList();
        Assert.True(matches.Count > 0,
            $"surgewave-broker.dll not found under '{artifacts}'. Was Kuestenlogik.Surgewave.Broker built?");
        return matches[0];
    }

    internal static string FindArtifactsRoot()
    {
        for (var d = new DirectoryInfo(AppContext.BaseDirectory); d is not null; d = d.Parent)
        {
            if (string.Equals(d.Name, "artifacts", StringComparison.OrdinalIgnoreCase)) return d.FullName;
            var candidate = Path.Combine(d.FullName, "artifacts");
            if (Directory.Exists(candidate)) return candidate;
        }
        throw new DirectoryNotFoundException(
            $"Could not locate the 'artifacts' output root walking up from {AppContext.BaseDirectory}.");
    }

    /// <summary>Removes a test's data directory; a leftover is harmless.</summary>
    public static void TryDelete(string dir)
    {
        try { if (Directory.Exists(dir)) Directory.Delete(dir, recursive: true); }
        catch { /* a leftover temp dir is harmless; Windows file locks can linger briefly */ }
    }
}

/// <summary>
/// The four ports a broker binds — Kafka, gRPC and REST, the second HTTP endpoint and replication — distinct, as
/// BrokerConfig requires, and ephemeral, as fixed defaults would collide across runs.
/// </summary>
internal sealed record BrokerPorts(int Kafka, int Grpc, int Http3, int Replication)
{
    public static BrokerPorts Reserve() =>
        new(BrokerProcess.FreeTcpPort(), BrokerProcess.FreeTcpPort(), BrokerProcess.FreeTcpPort(), BrokerProcess.FreeTcpPort());
}
