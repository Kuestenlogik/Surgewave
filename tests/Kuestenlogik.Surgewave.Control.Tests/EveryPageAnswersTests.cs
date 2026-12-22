using System.Diagnostics;
using System.Net;
using System.Reflection;
using System.Text;
using System.Text.RegularExpressions;
using Kuestenlogik.Surgewave.Control.Services;
using Microsoft.AspNetCore.Components;
using Microsoft.Extensions.Configuration;

namespace Kuestenlogik.Surgewave.Control.Tests;

/// <summary>
/// The started UI, with its shipped settings and no broker to ask: every page without a parameter answers. Pages that
/// read the browser's storage while they were prerendered, or that named a policy with authentication off, answered
/// 500, and those that ask for plugins kept the request for a minute (#280).
/// </summary>
public sealed partial class EveryPageAnswersTests
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(60);

    [Fact]
    public async Task EveryPage_WithoutABroker_Answers()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        var routes = Routes();
        Assert.Contains("/sql", routes);
        Assert.Contains("/topics/create", routes);

        await using var control = await ControlProcess.StartAsync(cancellationToken);
        using var http = new HttpClient(new HttpClientHandler { AllowAutoRedirect = false, CheckCertificateRevocationList = true })
        {
            BaseAddress = control.Address,
            Timeout = Patience,
        };

        var failed = new List<string>();
        await Parallel.ForEachAsync(
            routes,
            new ParallelOptions { MaxDegreeOfParallelism = 8, CancellationToken = cancellationToken },
            async (route, token) =>
            {
                var status = await StatusOfAsync(http, route, token);
                var expected = route == "/Account/Logout" ? HttpStatusCode.Redirect : HttpStatusCode.OK;
                if (status != expected)
                    lock (failed)
                        failed.Add($"{route}: {status?.ToString() ?? "no answer"}");
            });

        Assert.True(failed.Count == 0, string.Join('\n', failed) + "\n" + control.Output);

        // A page that needs a role says what is missing.
        var roles = await http.GetStringAsync("/roles", cancellationToken);
        Assert.Contains("Auth:Enabled", roles, StringComparison.Ordinal);
    }

    [Fact]
    public async Task WithAuthenticationButNoProvider_ItSaysSoAndDoesNotStart()
    {
        var failure = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await using var control = await ControlProcess.StartAsync(TestContext.Current.CancellationToken, ("Auth__Enabled", "true"));
        });

        Assert.Contains("Auth:Providers", failure.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(null, null, "localhost", 9092)]
    [InlineData("http://surgewave-broker:9093", null, "surgewave-broker", 9092)]
    [InlineData("https://surgewave.example:9093", "broker-1", "broker-1", 9192)]
    public void NativeEndpoint_IsTheRestEndpointsHost_UnlessOneIsNamed(string? apiUrl, string? host, string expectedHost, int port)
    {
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Broker:ApiUrl"] = apiUrl,
                ["Surgewave:Host"] = host,
                ["Surgewave:Port"] = port == 9092 ? null : "9192",
            })
            .Build();

        Assert.Equal((expectedHost, port), ConnectorMarketplaceService.NativeEndpoint(configuration));
    }

    private static List<string> Routes() =>
    [
        .. typeof(ConnectorMarketplaceService).Assembly.GetTypes()
            .SelectMany(type => type.GetCustomAttributes<RouteAttribute>())
            .Select(route => route.Template)
            .Where(template => !template.Contains('{', StringComparison.Ordinal))
            .Distinct()
            .Order(StringComparer.Ordinal)
    ];

    private static async Task<HttpStatusCode?> StatusOfAsync(HttpClient http, string route, CancellationToken cancellationToken)
    {
        try
        {
            using var response = await http.GetAsync(new Uri(route, UriKind.Relative), cancellationToken);
            return response.StatusCode;
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException && !cancellationToken.IsCancellationRequested)
        {
            return null;
        }
    }

    private sealed partial class ControlProcess : IAsyncDisposable
    {
        private readonly Process _process;
        private readonly DirectoryInfo _data = Directory.CreateTempSubdirectory("surgewave-control-");
        private readonly StringBuilder _output = new();
        private readonly TaskCompletionSource<Uri> _address = new(TaskCreationOptions.RunContinuationsAsynchronously);

        private ControlProcess((string Name, string Value)[] settings)
        {
            var start = new ProcessStartInfo("dotnet")
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                WorkingDirectory = AppContext.BaseDirectory,
            };
            start.ArgumentList.Add(Path.Combine(AppContext.BaseDirectory, "surgewave-control.dll"));
            start.Environment["ASPNETCORE_ENVIRONMENT"] = "Production";
            start.Environment["Kestrel__Endpoints__Http__Url"] = "http://127.0.0.1:0";
            // Port 1: nobody listens there.
            start.Environment["Broker__ApiUrl"] = "http://127.0.0.1:1";
            start.Environment["Surgewave__Port"] = "1";
            start.Environment["Surgewave__Roles__StorePath"] = Path.Combine(_data.FullName, "roles.json");
            start.Environment["Surgewave__Alerting__StorePath"] = Path.Combine(_data.FullName, "alerts.json");

            foreach (var (name, value) in settings)
                start.Environment[name] = value;

            _process = new Process { StartInfo = start, EnableRaisingEvents = true };
            _process.OutputDataReceived += (_, line) => Read(line.Data);
            _process.ErrorDataReceived += (_, line) => Read(line.Data);
            _process.Exited += (_, _) =>
            {
                // For what it wrote last.
                _process.WaitForExit();
                _address.TrySetException(new InvalidOperationException("Surgewave Control exited: " + Output));
            };
        }

        public Uri Address => _address.Task.Result;

        public string Output
        {
            get
            {
                lock (_output)
                    return _output.ToString();
            }
        }

        public static async Task<ControlProcess> StartAsync(CancellationToken cancellationToken, params (string Name, string Value)[] settings)
        {
            var control = new ControlProcess(settings);
            try
            {
                control._process.Start();
                control._process.BeginOutputReadLine();
                control._process.BeginErrorReadLine();
                await control._address.Task.WaitAsync(Patience, cancellationToken);
                return control;
            }
            catch
            {
                await control.DisposeAsync();
                throw;
            }
        }

        public async ValueTask DisposeAsync()
        {
            if (!_process.HasExited)
            {
                _process.Kill(entireProcessTree: true);
                await _process.WaitForExitAsync(CancellationToken.None);
            }

            _process.Dispose();
            _data.Delete(recursive: true);
        }

        private void Read(string? line)
        {
            if (line is null)
                return;
            lock (_output)
                _output.AppendLine(line);
            if (ListeningPattern().Match(line) is { Success: true } match)
                _address.TrySetResult(new Uri(match.Groups["url"].Value));
        }

        [GeneratedRegex(@"Now listening on: (?<url>\S+)")]
        private static partial Regex ListeningPattern();
    }
}
