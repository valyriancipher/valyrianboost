param(
    [int]$Port = 8787,
    [switch]$NoBrowser
)

$ErrorActionPreference = "Stop"

Add-Type -AssemblyName System.Net.Http

$csharpSource = @"
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace ValyrianBoost
{
    public static class JsonUtil
    {
        public static string Escape(string s)
        {
            if (s == null) return "";
            var sb = new StringBuilder(s.Length + 8);
            foreach (char c in s)
            {
                switch (c)
                {
                    case '\\': sb.Append("\\\\"); break;
                    case '"': sb.Append("\\\""); break;
                    case '\b': sb.Append("\\b"); break;
                    case '\f': sb.Append("\\f"); break;
                    case '\n': sb.Append("\\n"); break;
                    case '\r': sb.Append("\\r"); break;
                    case '\t': sb.Append("\\t"); break;
                    default:
                        if (c < 32) sb.AppendFormat("\\u{0:x4}", (int)c);
                        else sb.Append(c);
                        break;
                }
            }
            return sb.ToString();
        }

        public static string Str(string s)
        {
            if (s == null) return "null";
            return "\"" + Escape(s) + "\"";
        }

        public static string Num(double v)
        {
            if (double.IsNaN(v) || double.IsInfinity(v)) return "0";
            return v.ToString("0.###", System.Globalization.CultureInfo.InvariantCulture);
        }

        public static Dictionary<string, string> ParseFlatObject(string json)
        {
            var dict = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            if (string.IsNullOrWhiteSpace(json)) return dict;
            int i = 0;
            int len = json.Length;
            SkipWs(json, ref i);
            if (i >= len || json[i] != '{') return dict;
            i++;
            while (i < len)
            {
                SkipWs(json, ref i);
                if (i >= len || json[i] == '}') break;
                if (json[i] == ',') { i++; continue; }
                string key = ReadString(json, ref i);
                SkipWs(json, ref i);
                if (i < len && json[i] == ':') i++;
                SkipWs(json, ref i);
                string val = ReadValue(json, ref i);
                if (key != null) dict[key] = val ?? "";
            }
            return dict;
        }

        private static void SkipWs(string s, ref int i)
        {
            while (i < s.Length && char.IsWhiteSpace(s[i])) i++;
        }

        private static string ReadString(string s, ref int i)
        {
            if (i >= s.Length || s[i] != '"') return null;
            i++;
            var sb = new StringBuilder();
            while (i < s.Length)
            {
                char c = s[i++];
                if (c == '"') break;
                if (c == '\\' && i < s.Length)
                {
                    char e = s[i++];
                    switch (e)
                    {
                        case '"': sb.Append('"'); break;
                        case '\\': sb.Append('\\'); break;
                        case '/': sb.Append('/'); break;
                        case 'b': sb.Append('\b'); break;
                        case 'f': sb.Append('\f'); break;
                        case 'n': sb.Append('\n'); break;
                        case 'r': sb.Append('\r'); break;
                        case 't': sb.Append('\t'); break;
                        case 'u':
                            if (i + 4 <= s.Length)
                            {
                                string hex = s.Substring(i, 4);
                                int code;
                                if (int.TryParse(hex, System.Globalization.NumberStyles.HexNumber, null, out code))
                                    sb.Append((char)code);
                                i += 4;
                            }
                            break;
                        default: sb.Append(e); break;
                    }
                }
                else
                {
                    sb.Append(c);
                }
            }
            return sb.ToString();
        }

        private static string ReadValue(string s, ref int i)
        {
            if (i >= s.Length) return "";
            if (s[i] == '"') return ReadString(s, ref i);
            int start = i;
            while (i < s.Length && s[i] != ',' && s[i] != '}') i++;
            string raw = s.Substring(start, i - start).Trim();
            if (raw == "null") return "";
            return raw;
        }
    }

    public class SegmentState
    {
        public int Index;
        public long Start;
        public long End;
        public long Downloaded;
        public long BufferedBytes;
        public long FlushedBytes;
        public double SpeedBps;
        public int Retries;
        public string Status = "pending";
        public string LastError = "";
        internal long LastSpeedBytes;
        internal long LastSpeedTick;
        internal readonly object Sync = new object();

        public long TotalLength { get { return End >= Start ? (End - Start + 1) : 0; } }
    }

    public class DownloadJob
    {
        public string Id;
        public string Url;
        public string FileName;
        public string FilePath;
        public string Mode;
        public int Connections;
        public int BufferKb;
        public bool RangeSupported;
        public long TotalBytes;
        public long DownloadedBytes;
        public long FlushedBytes;
        public long BufferedBytes;
        public double RawSpeedBps;
        public double SmoothedSpeedBps;
        public double PeakSpeedBps;
        public double EtaSeconds;
        public int TotalRetries;
        public string Status = "probing"; // probing, downloading, paused, completed, error, cancelled
        public string ErrorMessage = "";
        public string CreatedAt;
        public double ElapsedSeconds;
        public List<SegmentState> Segments = new List<SegmentState>();
        public CancellationTokenSource Cts;
        public readonly object FileLock = new object();
        public readonly object SegmentsLock = new object();
        internal FileStream OutputStream;
        internal Stopwatch Watch = new Stopwatch();
        internal long LastGlobalBytes;
        internal long LastGlobalTick;
        internal double BaselineBeforePauseElapsed;
        internal volatile bool PauseRequested;
        internal volatile bool CancelRequested;
    }

    public class SpeedSample
    {
        public long T;
        public double RawMbps;
        public double SmoothMbps;
        public double BufferMb;
        public int ActiveStreams;
    }

    public class Engine
    {
        private readonly string _webDir;
        private readonly string _downloadsDir;
        private readonly int _port;
        private TcpListener _listener;
        private volatile bool _running;

        private readonly ConcurrentDictionary<string, DownloadJob> _jobs = new ConcurrentDictionary<string, DownloadJob>();
        private readonly List<string> _jobOrder = new List<string>();
        private readonly object _jobOrderLock = new object();

        private readonly object _telemetryLock = new object();
        private readonly Queue<SpeedSample> _history = new Queue<SpeedSample>();
        private readonly Queue<double> _latencyWindow = new Queue<double>();
        private double _baselineMbps = 0;
        private string _activeMode = "balanced"; // realtime, balanced, turbo
        private int _defaultConnections = 6;
        private int _defaultBufferKb = 2048;
        private string _probeUrl = "https://www.cloudflare.com/cdn-cgi/trace";
        private bool _probeEnabled = true;

        private double _lastLatencyMs = 0;
        private double _jitterMs = 0;
        private double _lossPercent = 0;
        private int _probeSent = 0;
        private int _probeFailed = 0;
        private string _probeStatus = "idle";
        private double _stabilityScore = 100;
        private double _currentRawMbps = 0;
        private double _currentSmoothMbps = 0;
        private double _totalBufferedMb = 0;
        private int _activeStreamCount = 0;

        // Self-test comparison state
        private readonly object _benchLock = new object();
        private string _benchStatus = "idle";
        private double _benchSingleMbps = 0;
        private double _benchMultiMbps = 0;
        private int _benchStreams = 8;
        private double _benchSpeedup = 0;
        private string _benchNote = "";
        private readonly Random _rng = new Random();

        public Engine(string webDir, string downloadsDir, int port)
        {
            _webDir = webDir;
            _downloadsDir = downloadsDir;
            _port = port;
            Directory.CreateDirectory(_downloadsDir);

            // Unlock high parallel connections and eliminate ThreadPool ramp-up stalls in .NET Framework
            ServicePointManager.DefaultConnectionLimit = 64;
            ServicePointManager.Expect100Continue = false;
            ServicePointManager.UseNagleAlgorithm = false;
            ServicePointManager.SecurityProtocol = SecurityProtocolType.Tls12 | SecurityProtocolType.Tls11 | SecurityProtocolType.Tls;
            int minWorker, minIo;
            ThreadPool.GetMinThreads(out minWorker, out minIo);
            ThreadPool.SetMinThreads(Math.Max(minWorker, 64), Math.Max(minIo, 64));
        }

        public void Start()
        {
            _running = true;
            _listener = new TcpListener(IPAddress.Loopback, _port);
            _listener.Start();

            Task.Run(() => TelemetryLoop());
            Task.Run(() => ProbeLoop());

            while (_running)
            {
                try
                {
                    var client = _listener.AcceptTcpClient();
                    ThreadPool.QueueUserWorkItem(_ => HandleClient(client));
                }
                catch
                {
                    if (!_running) break;
                }
            }
        }

        public void Stop()
        {
            _running = false;
            try { if (_listener != null) _listener.Stop(); } catch { }
            foreach (var job in _jobs.Values)
            {
                try { if (job.Cts != null) job.Cts.Cancel(); } catch { }
            }
        }

        private void TelemetryLoop()
        {
            long prevTicks = Stopwatch.GetTimestamp();
            while (_running)
            {
                Thread.Sleep(350);
                long nowTicks = Stopwatch.GetTimestamp();
                double dt = (nowTicks - prevTicks) / (double)Stopwatch.Frequency;
                if (dt <= 0.01) dt = 0.35;
                prevTicks = nowTicks;

                double aggRawBps = 0;
                double aggBuffered = 0;
                int activeStreams = 0;

                foreach (var job in _jobs.Values)
                {
                    if (job.Status == "downloading")
                    {
                        long curBytes = 0;
                        long curFlushed = 0;
                        long curBuffered = 0;
                        int retries = 0;
                        int jobActiveStreams = 0;

                        SegmentState[] segSnapshot;
                        lock (job.SegmentsLock) segSnapshot = job.Segments.ToArray();
                        foreach (var seg in segSnapshot)
                        {
                            long d = Interlocked.Read(ref seg.Downloaded);
                            long f = Interlocked.Read(ref seg.FlushedBytes);
                            long b = Interlocked.Read(ref seg.BufferedBytes);
                            curBytes += d;
                            curFlushed += f;
                            curBuffered += b;
                            retries += seg.Retries;

                            long segDelta = d - seg.LastSpeedBytes;
                            double segDt = (nowTicks - (seg.LastSpeedTick == 0 ? prevTicks : seg.LastSpeedTick)) / (double)Stopwatch.Frequency;
                            if (segDt > 0.05 && seg.Status == "downloading")
                            {
                                double inst = Math.Max(0, segDelta / segDt);
                                seg.SpeedBps = seg.SpeedBps <= 0 ? inst : (seg.SpeedBps * 0.6 + inst * 0.4);
                                seg.LastSpeedBytes = d;
                                seg.LastSpeedTick = nowTicks;
                            }
                            else if (seg.Status != "downloading")
                            {
                                seg.SpeedBps *= 0.5;
                            }

                            if (seg.Status == "downloading" || seg.Status == "connecting" || seg.Status == "retrying")
                                jobActiveStreams++;
                        }

                        long globalDelta = curBytes - job.LastGlobalBytes;
                        if (job.LastGlobalTick == 0) globalDelta = 0;
                        double rawBps = Math.Max(0, globalDelta / dt);
                        job.LastGlobalBytes = curBytes;
                        job.LastGlobalTick = nowTicks;

                        job.DownloadedBytes = curBytes;
                        job.FlushedBytes = curFlushed;
                        job.BufferedBytes = curBuffered;
                        job.TotalRetries = retries;
                        job.RawSpeedBps = rawBps;

                        double alpha = job.Mode == "realtime" ? 0.55 : (job.Mode == "turbo" ? 0.28 : 0.35);
                        job.SmoothedSpeedBps = job.SmoothedSpeedBps <= 0 ? rawBps : (job.SmoothedSpeedBps * (1 - alpha) + rawBps * alpha);
                        if (job.SmoothedSpeedBps > job.PeakSpeedBps) job.PeakSpeedBps = job.SmoothedSpeedBps;
                        job.ElapsedSeconds = job.BaselineBeforePauseElapsed + job.Watch.Elapsed.TotalSeconds;

                        if (job.TotalBytes > 0 && job.SmoothedSpeedBps > 100)
                            job.EtaSeconds = Math.Max(0, (job.TotalBytes - curBytes) / job.SmoothedSpeedBps);
                        else
                            job.EtaSeconds = 0;

                        aggRawBps += rawBps;
                        aggBuffered += curBuffered;
                        activeStreams += jobActiveStreams;
                    }
                    else
                    {
                        job.RawSpeedBps = 0;
                        job.SmoothedSpeedBps *= 0.5;
                    }
                }

                double rawMbps = (aggRawBps * 8.0) / 1000000.0;
                double smoothAlpha = _activeMode == "realtime" ? 0.55 : (_activeMode == "turbo" ? 0.25 : 0.35);

                lock (_telemetryLock)
                {
                    _currentRawMbps = rawMbps;
                    _currentSmoothMbps = _currentSmoothMbps <= 0 ? rawMbps : (_currentSmoothMbps * (1 - smoothAlpha) + rawMbps * smoothAlpha);
                    _totalBufferedMb = aggBuffered / (1024.0 * 1024.0);
                    _activeStreamCount = activeStreams;

                    _history.Enqueue(new SpeedSample
                    {
                        T = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                        RawMbps = rawMbps,
                        SmoothMbps = _currentSmoothMbps,
                        BufferMb = _totalBufferedMb,
                        ActiveStreams = activeStreams
                    });
                    while (_history.Count > 60) _history.Dequeue();
                }
            }
        }

        private void ProbeLoop()
        {
            while (_running)
            {
                bool enabled;
                string url;
                lock (_telemetryLock)
                {
                    enabled = _probeEnabled;
                    url = _probeUrl;
                }

                if (enabled && IsValidHttpUrl(url))
                {
                    var sw = Stopwatch.StartNew();
                    try
                    {
                        var req = (HttpWebRequest)WebRequest.Create(url);
                        req.Method = "HEAD";
                        req.Timeout = 3500;
                        req.ReadWriteTimeout = 3500;
                        req.UserAgent = "ValyrianBoost/1.0";
                        req.AllowAutoRedirect = true;
                        using (var resp = (HttpWebResponse)req.GetResponse())
                        {
                            sw.Stop();
                        }
                        RecordProbeResult(true, sw.Elapsed.TotalMilliseconds);
                    }
                    catch (WebException wex)
                    {
                        if (wex.Response != null)
                        {
                            // Server responded (e.g. 405 Method Not Allowed) -> still measured RTT!
                            try { wex.Response.Close(); } catch { }
                            sw.Stop();
                            RecordProbeResult(true, sw.Elapsed.TotalMilliseconds);
                        }
                        else
                        {
                            RecordProbeResult(false, 0);
                        }
                    }
                    catch
                    {
                        RecordProbeResult(false, 0);
                    }
                }
                else
                {
                    lock (_telemetryLock) _probeStatus = "paused";
                }

                for (int i = 0; i < 25 && _running; i++) Thread.Sleep(100);
            }
        }

        private void RecordProbeResult(bool ok, double ms)
        {
            lock (_telemetryLock)
            {
                _probeSent++;
                if (!ok)
                {
                    _probeFailed++;
                    _probeStatus = "unreachable";
                }
                else
                {
                    _probeStatus = "online";
                    if (ms > 0)
                    {
                        _lastLatencyMs = ms;
                        _latencyWindow.Enqueue(ms);
                        while (_latencyWindow.Count > 12) _latencyWindow.Dequeue();

                        if (_latencyWindow.Count >= 2)
                        {
                            var arr = _latencyWindow.ToArray();
                            double sumDiff = 0;
                            for (int i = 1; i < arr.Length; i++)
                                sumDiff += Math.Abs(arr[i] - arr[i - 1]);
                            _jitterMs = sumDiff / (arr.Length - 1);
                        }
                        else
                        {
                            _jitterMs = 0;
                        }
                    }
                }

                _lossPercent = _probeSent > 0 ? (_probeFailed * 100.0 / _probeSent) : 0;

                // Stability score 0-100 based on latency, jitter, and loss
                double score = 100.0;
                if (_probeStatus == "unreachable") score -= 45;
                score -= Math.Min(35, _lossPercent * 1.4);
                score -= Math.Min(25, _jitterMs * 0.45);
                if (_lastLatencyMs > 120) score -= Math.Min(20, (_lastLatencyMs - 120) * 0.08);
                _stabilityScore = Math.Max(0, Math.Min(100, score));
            }
        }

        private static bool IsValidHttpUrl(string url)
        {
            Uri u;
            return Uri.TryCreate(url, UriKind.Absolute, out u) && (u.Scheme == "http" || u.Scheme == "https");
        }

        private static string SanitizeFileName(string name)
        {
            if (string.IsNullOrWhiteSpace(name)) name = "download.bin";
            try { name = Path.GetFileName(name); } catch { name = "download.bin"; }
            foreach (char c in Path.GetInvalidFileNameChars())
                name = name.Replace(c, '_');
            name = name.Trim().Trim('.');
            if (string.IsNullOrWhiteSpace(name)) name = "download.bin";
            if (name.Length > 140) name = name.Substring(0, 140);
            return name;
        }

        private string GetUniqueFilePath(string rawName)
        {
            string clean = SanitizeFileName(rawName);
            string baseName = Path.GetFileNameWithoutExtension(clean);
            string ext = Path.GetExtension(clean);
            string candidate = Path.Combine(_downloadsDir, clean);
            int counter = 1;
            while (File.Exists(candidate) || _jobs.Values.Any(j => string.Equals(j.FilePath, candidate, StringComparison.OrdinalIgnoreCase) && (j.Status == "downloading" || j.Status == "probing" || j.Status == "paused")))
            {
                candidate = Path.Combine(_downloadsDir, string.Format("{0} ({1}){2}", baseName, counter++, ext));
            }
            return candidate;
        }

        private static string ExtractFileName(string url, WebResponse resp)
        {
            try
            {
                string cd = resp.Headers["Content-Disposition"];
                if (!string.IsNullOrEmpty(cd))
                {
                    int idx = cd.IndexOf("filename*=", StringComparison.OrdinalIgnoreCase);
                    if (idx >= 0)
                    {
                        string part = cd.Substring(idx + 10).Split(';')[0].Trim().Trim('"');
                        int qq = part.IndexOf("''");
                        if (qq >= 0) part = part.Substring(qq + 2);
                        return SanitizeFileName(Uri.UnescapeDataString(part));
                    }
                    idx = cd.IndexOf("filename=", StringComparison.OrdinalIgnoreCase);
                    if (idx >= 0)
                    {
                        string part = cd.Substring(idx + 9).Split(';')[0].Trim().Trim('"');
                        return SanitizeFileName(part);
                    }
                }
            }
            catch { }

            try
            {
                var uri = new Uri(url);
                string seg = uri.Segments.LastOrDefault();
                if (!string.IsNullOrEmpty(seg) && seg != "/")
                {
                    string un = Uri.UnescapeDataString(seg.Trim('/'));
                    if (!string.IsNullOrWhiteSpace(un)) return SanitizeFileName(un);
                }
            }
            catch { }
            return "download-" + DateTime.Now.ToString("HHmmss") + ".bin";
        }

        private DownloadJob CreateDownload(string url, string mode, int connections, int bufferKb, string customName)
        {
            if (connections < 1) connections = 1;
            if (connections > 16) connections = 16;
            if (bufferKb < 64) bufferKb = 64;
            if (bufferKb > 16384) bufferKb = 16384;
            if (mode != "realtime" && mode != "balanced" && mode != "turbo") mode = _activeMode;

            var job = new DownloadJob
            {
                Id = Guid.NewGuid().ToString("N").Substring(0, 10),
                Url = url,
                FileName = string.IsNullOrWhiteSpace(customName) ? "Detecting file..." : SanitizeFileName(customName),
                Mode = mode,
                Connections = connections,
                BufferKb = bufferKb,
                Status = "probing",
                CreatedAt = DateTime.Now.ToString("HH:mm:ss"),
                Cts = new CancellationTokenSource()
            };

            _jobs[job.Id] = job;
            lock (_jobOrderLock) _jobOrder.Insert(0, job.Id);

            Task.Run(() => StartJobAsync(job, false));
            return job;
        }

        private void ProbeTarget(string url, out long totalBytes, out bool rangeSupported, out string fileName)
        {
            totalBytes = -1;
            rangeSupported = false;
            fileName = null;

            // Try Range GET 0-0 first (most reliable way to detect exact size + Range support)
            try
            {
                var req = (HttpWebRequest)WebRequest.Create(url);
                req.Method = "GET";
                req.AddRange(0, 0);
                req.Timeout = 10000;
                req.ReadWriteTimeout = 10000;
                req.UserAgent = "ValyrianBoost/1.0";
                req.AllowAutoRedirect = true;
                using (var resp = (HttpWebResponse)req.GetResponse())
                {
                    fileName = ExtractFileName(resp.ResponseUri != null ? resp.ResponseUri.ToString() : url, resp);
                    string cr = resp.Headers["Content-Range"];
                    if (resp.StatusCode == HttpStatusCode.PartialContent && !string.IsNullOrEmpty(cr))
                    {
                        int slash = cr.LastIndexOf('/');
                        long parsed;
                        if (slash >= 0 && long.TryParse(cr.Substring(slash + 1).Trim(), out parsed) && parsed > 0)
                        {
                            totalBytes = parsed;
                            rangeSupported = true;
                            return;
                        }
                    }
                    if (resp.ContentLength > 0) totalBytes = resp.ContentLength;
                    string ar = resp.Headers["Accept-Ranges"];
                    rangeSupported = string.Equals(ar, "bytes", StringComparison.OrdinalIgnoreCase) && totalBytes > 0;
                    return;
                }
            }
            catch { }

            // Fallback HEAD
            try
            {
                var req = (HttpWebRequest)WebRequest.Create(url);
                req.Method = "HEAD";
                req.Timeout = 10000;
                req.UserAgent = "ValyrianBoost/1.0";
                req.AllowAutoRedirect = true;
                using (var resp = (HttpWebResponse)req.GetResponse())
                {
                    fileName = ExtractFileName(resp.ResponseUri != null ? resp.ResponseUri.ToString() : url, resp);
                    if (resp.ContentLength > 0) totalBytes = resp.ContentLength;
                    string ar = resp.Headers["Accept-Ranges"];
                    rangeSupported = string.Equals(ar, "bytes", StringComparison.OrdinalIgnoreCase) && totalBytes > 0;
                }
            }
            catch { }
        }

        private async Task StartJobAsync(DownloadJob job, bool isResume)
        {
            job.PauseRequested = false;
            job.CancelRequested = false;
            job.ErrorMessage = "";
            job.Cts = new CancellationTokenSource();
            var token = job.Cts.Token;

            try
            {
                if (!isResume)
                {
                    job.Status = "probing";
                    long totalBytes;
                    bool rangeSupported;
                    string detectedName;
                    ProbeTarget(job.Url, out totalBytes, out rangeSupported, out detectedName);

                    if (job.CancelRequested) { job.Status = "cancelled"; return; }

                    job.TotalBytes = totalBytes;
                    job.RangeSupported = rangeSupported;
                    if (job.FileName == "Detecting file..." && !string.IsNullOrWhiteSpace(detectedName))
                        job.FileName = detectedName;
                    job.FilePath = GetUniqueFilePath(job.FileName);
                    job.FileName = Path.GetFileName(job.FilePath);

                    int actualConns = (rangeSupported && totalBytes > 256 * 1024) ? job.Connections : 1;
                    job.Connections = actualConns;

                    lock (job.SegmentsLock)
                    {
                        job.Segments.Clear();
                        if (actualConns > 1 && totalBytes > 0)
                        {
                            long chunk = totalBytes / actualConns;
                            for (int i = 0; i < actualConns; i++)
                            {
                                long start = i * chunk;
                                long end = (i == actualConns - 1) ? (totalBytes - 1) : ((i + 1) * chunk - 1);
                                job.Segments.Add(new SegmentState { Index = i, Start = start, End = end, Status = "connecting" });
                            }
                        }
                        else
                        {
                            job.Segments.Add(new SegmentState { Index = 0, Start = 0, End = totalBytes > 0 ? totalBytes - 1 : -1, Status = "connecting" });
                        }
                    }

                    lock (job.FileLock)
                    {
                        if (job.OutputStream != null) { try { job.OutputStream.Dispose(); } catch { } }
                        job.OutputStream = new FileStream(job.FilePath, FileMode.Create, FileAccess.Write, FileShare.ReadWrite, 65536);
                        if (totalBytes > 0) job.OutputStream.SetLength(totalBytes);
                    }
                }
                else
                {
                    // Resume from saved offsets (reset cleanly to byte 0 if server does not support Range)
                    lock (job.SegmentsLock)
                    {
                        foreach (var seg in job.Segments)
                        {
                            if (!job.RangeSupported)
                            {
                                Interlocked.Exchange(ref seg.FlushedBytes, 0);
                                Interlocked.Exchange(ref seg.Downloaded, 0);
                                Interlocked.Exchange(ref seg.BufferedBytes, 0);
                                seg.Status = "connecting";
                                seg.LastError = "";
                            }
                            else if (seg.Status != "done")
                            {
                                seg.Status = "connecting";
                                seg.LastError = "";
                            }
                        }
                    }

                    lock (job.FileLock)
                    {
                        if (job.OutputStream != null) { try { job.OutputStream.Dispose(); } catch { } }
                        FileMode fm = job.RangeSupported ? FileMode.OpenOrCreate : FileMode.Create;
                        job.OutputStream = new FileStream(job.FilePath, fm, FileAccess.Write, FileShare.ReadWrite, 65536);
                    }
                }

                job.Status = "downloading";
                job.LastGlobalTick = 0;
                job.Watch.Restart();

                SegmentState[] activeSegs;
                lock (job.SegmentsLock)
                    activeSegs = job.Segments.Where(s => s.Status != "done").ToArray();

                var tasks = activeSegs
                    .Select(seg => Task.Run(() => DownloadSegment(job, seg, token), token))
                    .ToArray();

                await Task.WhenAll(tasks);

                job.Watch.Stop();
                job.BaselineBeforePauseElapsed += job.Watch.Elapsed.TotalSeconds;
                job.ElapsedSeconds = job.BaselineBeforePauseElapsed;
                job.BufferedBytes = 0;

                if (job.CancelRequested)
                {
                    job.Status = "cancelled";
                    TryDeleteFile(job.FilePath);
                }
                else if (job.PauseRequested)
                {
                    job.Status = "paused";
                }
                else if (job.Segments.All(s => s.Status == "done"))
                {
                    job.DownloadedBytes = job.Segments.Sum(s => Interlocked.Read(ref s.Downloaded));
                    job.FlushedBytes = job.Segments.Sum(s => Interlocked.Read(ref s.FlushedBytes));
                    if (job.TotalBytes <= 0) job.TotalBytes = job.DownloadedBytes;
                    job.EtaSeconds = 0;
                    job.Status = "completed";
                }
                else
                {
                    var failed = job.Segments.FirstOrDefault(s => s.Status == "error");
                    job.ErrorMessage = failed != null ? failed.LastError : "One or more streams failed.";
                    job.Status = "error";
                }
            }
            catch (OperationCanceledException)
            {
                job.Watch.Stop();
                job.BaselineBeforePauseElapsed += job.Watch.Elapsed.TotalSeconds;
                if (job.CancelRequested)
                {
                    job.Status = "cancelled";
                    TryDeleteFile(job.FilePath);
                }
                else if (job.PauseRequested)
                {
                    job.Status = "paused";
                }
            }
            catch (Exception ex)
            {
                job.Watch.Stop();
                job.ErrorMessage = ex.Message;
                job.Status = "error";
            }
            finally
            {
                lock (job.FileLock)
                {
                    if (job.OutputStream != null)
                    {
                        try { job.OutputStream.Flush(false); } catch { }
                        try { job.OutputStream.Dispose(); } catch { }
                        job.OutputStream = null;
                    }
                }
            }
        }

        private void DownloadSegment(DownloadJob job, SegmentState seg, CancellationToken token)
        {
            int maxRetries = job.Mode == "turbo" ? 12 : (job.Mode == "balanced" ? 8 : 5);
            int flushThreshold = Math.Max(64 * 1024, (job.BufferKb * 1024) / Math.Max(1, job.Connections));
            var netBuf = new byte[64 * 1024];
            var ramBuf = new MemoryStream(flushThreshold + 64 * 1024);

            while (true)
            {
                if (token.IsCancellationRequested || job.PauseRequested || job.CancelRequested)
                {
                    FlushSegmentBuffer(job, seg, ramBuf);
                    seg.Status = job.CancelRequested ? "cancelled" : "paused";
                    return;
                }

                long startOffset = seg.Start + Interlocked.Read(ref seg.FlushedBytes);
                if (seg.End >= 0 && startOffset > seg.End)
                {
                    seg.Status = "done";
                    Interlocked.Exchange(ref seg.BufferedBytes, 0);
                    return;
                }

                try
                {
                    seg.Status = "connecting";
                    var req = (HttpWebRequest)WebRequest.Create(job.Url);
                    req.Method = "GET";
                    req.Timeout = 15000;
                    req.ReadWriteTimeout = 15000;
                    req.UserAgent = "ValyrianBoost/1.0";
                    req.KeepAlive = true;
                    req.AllowAutoRedirect = true;

                    if (job.RangeSupported && seg.End >= 0)
                        req.AddRange(startOffset, seg.End);

                    using (token.Register(() => { try { req.Abort(); } catch { } }))
                    using (var resp = (HttpWebResponse)req.GetResponse())
                    using (var stream = resp.GetResponseStream())
                    {
                        seg.Status = "downloading";
                        ramBuf.SetLength(0);
                        Interlocked.Exchange(ref seg.BufferedBytes, 0);
                        Interlocked.Exchange(ref seg.Downloaded, Interlocked.Read(ref seg.FlushedBytes));

                        int read;
                        while ((read = stream.Read(netBuf, 0, netBuf.Length)) > 0)
                        {
                            if (token.IsCancellationRequested || job.PauseRequested || job.CancelRequested)
                            {
                                FlushSegmentBuffer(job, seg, ramBuf);
                                seg.Status = job.CancelRequested ? "cancelled" : "paused";
                                return;
                            }

                            int toWrite = read;
                            if (seg.End >= 0)
                            {
                                long remaining = seg.End - (seg.Start + Interlocked.Read(ref seg.Downloaded)) + 1;
                                if (remaining <= 0) break;
                                if (toWrite > remaining) toWrite = (int)remaining;
                            }

                            ramBuf.Write(netBuf, 0, toWrite);
                            Interlocked.Add(ref seg.Downloaded, toWrite);
                            Interlocked.Exchange(ref seg.BufferedBytes, ramBuf.Length);

                            if (ramBuf.Length >= flushThreshold)
                            {
                                FlushSegmentBuffer(job, seg, ramBuf);
                            }

                            if (seg.End >= 0 && (seg.Start + Interlocked.Read(ref seg.Downloaded)) > seg.End)
                                break;
                        }

                        FlushSegmentBuffer(job, seg, ramBuf);

                        if (seg.End < 0 || (seg.Start + Interlocked.Read(ref seg.FlushedBytes)) > seg.End)
                        {
                            seg.Status = "done";
                            seg.SpeedBps = 0;
                            Interlocked.Exchange(ref seg.BufferedBytes, 0);
                            return;
                        }
                    }
                }
                catch (Exception ex)
                {
                    FlushSegmentBuffer(job, seg, ramBuf);
                    if (token.IsCancellationRequested || job.PauseRequested || job.CancelRequested)
                    {
                        seg.Status = job.CancelRequested ? "cancelled" : "paused";
                        return;
                    }

                    // Reset downloaded back to flushed bytes so retry resumes cleanly from disk
                    Interlocked.Exchange(ref seg.Downloaded, Interlocked.Read(ref seg.FlushedBytes));
                    Interlocked.Exchange(ref seg.BufferedBytes, 0);

                    seg.Retries++;
                    seg.LastError = ex.Message;

                    if (!job.RangeSupported || seg.Retries > maxRetries)
                    {
                        seg.Status = "error";
                        return;
                    }

                    seg.Status = "retrying";
                    int delayMs = Math.Min(4000, 350 * (int)Math.Pow(1.5, Math.Min(seg.Retries, 6)));
                    try { Task.Delay(delayMs, token).Wait(); } catch { return; }
                }
            }
        }

        private void FlushSegmentBuffer(DownloadJob job, SegmentState seg, MemoryStream ramBuf)
        {
            if (ramBuf.Length == 0) return;
            long count = ramBuf.Length;
            byte[] data = ramBuf.ToArray();
            long writeOffset = seg.Start + Interlocked.Read(ref seg.FlushedBytes);

            lock (job.FileLock)
            {
                if (job.OutputStream != null)
                {
                    job.OutputStream.Seek(writeOffset, SeekOrigin.Begin);
                    job.OutputStream.Write(data, 0, data.Length);
                    job.OutputStream.Flush(false);
                }
                else
                {
                    using (var fs = new FileStream(job.FilePath, FileMode.OpenOrCreate, FileAccess.Write, FileShare.ReadWrite))
                    {
                        fs.Seek(writeOffset, SeekOrigin.Begin);
                        fs.Write(data, 0, data.Length);
                        fs.Flush(false);
                    }
                }
            }

            Interlocked.Add(ref seg.FlushedBytes, count);
            ramBuf.SetLength(0);
            Interlocked.Exchange(ref seg.BufferedBytes, 0);
        }

        private static void TryDeleteFile(string path)
        {
            if (string.IsNullOrEmpty(path)) return;
            try { if (File.Exists(path)) File.Delete(path); } catch { }
        }

        private void RunLocalSelfTest(int streams)
        {
            lock (_benchLock)
            {
                if (_benchStatus == "running") return;
                _benchStatus = "running";
                _benchStreams = Math.Max(2, Math.Min(16, streams));
                _benchSingleMbps = 0;
                _benchMultiMbps = 0;
                _benchSpeedup = 0;
                _benchNote = "Running 1-stream vs " + _benchStreams + "-stream benchmark against throttled loopback endpoint...";
            }

            Task.Run(() =>
            {
                try
                {
                    const int totalBytes = 6 * 1024 * 1024; // 6 MB simulated throttled server (e.g. per-connection limit)
                    string url = string.Format("http://127.0.0.1:{0}/api/mock-file?size={1}&capBps=900000", _port, totalBytes);

                    // 1-stream baseline
                    var sw1 = Stopwatch.StartNew();
                    DownloadToNull(url, 0, totalBytes - 1);
                    sw1.Stop();
                    double singleMbps = (totalBytes * 8.0 / 1000000.0) / Math.Max(0.05, sw1.Elapsed.TotalSeconds);

                    // Multi-stream parallel
                    int n = _benchStreams;
                    long chunk = totalBytes / n;
                    var sw2 = Stopwatch.StartNew();
                    var tasks = new Task[n];
                    for (int i = 0; i < n; i++)
                    {
                        long s = i * chunk;
                        long e = (i == n - 1) ? (totalBytes - 1) : ((i + 1) * chunk - 1);
                        tasks[i] = Task.Run(() => DownloadToNull(url, s, e));
                    }
                    Task.WaitAll(tasks);
                    sw2.Stop();
                    double multiMbps = (totalBytes * 8.0 / 1000000.0) / Math.Max(0.05, sw2.Elapsed.TotalSeconds);

                    lock (_benchLock)
                    {
                        _benchSingleMbps = singleMbps;
                        _benchMultiMbps = multiMbps;
                        _benchSpeedup = singleMbps > 0 ? multiMbps / singleMbps : 1;
                        _benchStatus = "done";
                        _benchNote = string.Format("Simulated server capped each connection at ~7.2 Mbps. Multi-stream ({0}x) hit {1:0.0} Mbps ({2:0.0}x faster).", n, multiMbps, _benchSpeedup);
                    }
                }
                catch (Exception ex)
                {
                    lock (_benchLock)
                    {
                        _benchStatus = "error";
                        _benchNote = "Benchmark error: " + ex.Message;
                    }
                }
            });
        }

        private static void DownloadToNull(string url, long start, long end)
        {
            var req = (HttpWebRequest)WebRequest.Create(url);
            req.Method = "GET";
            req.AddRange(start, end);
            req.Timeout = 15000;
            req.KeepAlive = false;
            var buf = new byte[32 * 1024];
            using (var resp = (HttpWebResponse)req.GetResponse())
            using (var s = resp.GetResponseStream())
            {
                while (s.Read(buf, 0, buf.Length) > 0) { }
            }
        }

        private void HandleClient(TcpClient client)
        {
            using (client)
            {
                try
                {
                    client.ReceiveTimeout = 10000;
                    client.SendTimeout = 30000;
                    using (var stream = client.GetStream())
                    {
                        // Read headers
                        var headerBuf = new MemoryStream();
                        int prev3 = 0, prev2 = 0, prev1 = 0, b;
                        int headerBytes = 0;
                        while ((b = stream.ReadByte()) != -1)
                        {
                            headerBuf.WriteByte((byte)b);
                            headerBytes++;
                            if (headerBytes > 65536) return;
                            if (prev3 == '\r' && prev2 == '\n' && prev1 == '\r' && b == '\n') break;
                            prev3 = prev2; prev2 = prev1; prev1 = b;
                        }
                        if (headerBytes == 0) return;

                        string headerText = Encoding.ASCII.GetString(headerBuf.ToArray());
                        var lines = headerText.Split(new[] { "\r\n" }, StringSplitOptions.None);
                        if (lines.Length == 0) return;
                        var reqLine = lines[0].Split(' ');
                        if (reqLine.Length < 2) return;

                        string method = reqLine[0].ToUpperInvariant();
                        string rawTarget = reqLine[1];
                        string path = rawTarget;
                        string query = "";
                        int qIdx = rawTarget.IndexOf('?');
                        if (qIdx >= 0)
                        {
                            path = rawTarget.Substring(0, qIdx);
                            query = rawTarget.Substring(qIdx + 1);
                        }

                        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                        for (int i = 1; i < lines.Length; i++)
                        {
                            if (string.IsNullOrEmpty(lines[i])) break;
                            int colon = lines[i].IndexOf(':');
                            if (colon > 0)
                                headers[lines[i].Substring(0, colon).Trim()] = lines[i].Substring(colon + 1).Trim();
                        }

                        int contentLength = 0;
                        if (headers.ContainsKey("Content-Length")) int.TryParse(headers["Content-Length"], out contentLength);
                        string body = "";
                        if (contentLength > 0 && contentLength < 1024 * 1024)
                        {
                            var bodyBytes = new byte[contentLength];
                            int readTotal = 0;
                            while (readTotal < contentLength)
                            {
                                int r = stream.Read(bodyBytes, readTotal, contentLength - readTotal);
                                if (r <= 0) break;
                                readTotal += r;
                            }
                            body = Encoding.UTF8.GetString(bodyBytes, 0, readTotal);
                        }

                        RouteRequest(stream, method, path, query, headers, body);
                    }
                }
                catch { }
            }
        }

        private bool IsAllowedLocalOrigin(Dictionary<string, string> headers)
        {
            if (headers.ContainsKey("Sec-Fetch-Site"))
            {
                string sfs = headers["Sec-Fetch-Site"].Trim();
                if (!string.IsNullOrEmpty(sfs) &&
                    !sfs.Equals("same-origin", StringComparison.OrdinalIgnoreCase) &&
                    !sfs.Equals("none", StringComparison.OrdinalIgnoreCase))
                {
                    return false;
                }
            }
            if (headers.ContainsKey("Origin"))
            {
                string origin = headers["Origin"].Trim().TrimEnd('/');
                string allowed1 = "http://127.0.0.1:" + _port;
                string allowed2 = "http://localhost:" + _port;
                if (!origin.Equals(allowed1, StringComparison.OrdinalIgnoreCase) &&
                    !origin.Equals(allowed2, StringComparison.OrdinalIgnoreCase))
                {
                    return false;
                }
            }
            return true;
        }

        private void RouteRequest(NetworkStream stream, string method, string path, string query, Dictionary<string, string> headers, string body)
        {
            if (method == "OPTIONS")
            {
                SendResponse(stream, "403 Forbidden", "text/plain", new byte[0]);
                return;
            }

            if (method == "POST" && !IsAllowedLocalOrigin(headers))
            {
                SendJson(stream, "403 Forbidden", "{\"error\":\"Cross-origin requests are blocked for security.\"}");
                return;
            }

            if (path == "/api/state" && method == "GET")
            {
                SendJson(stream, "200 OK", BuildStateJson());
                return;
            }

            if (path == "/api/download" && method == "POST")
            {
                var p = JsonUtil.ParseFlatObject(body);
                string url = p.ContainsKey("url") ? p["url"].Trim() : "";
                if (!IsValidHttpUrl(url))
                {
                    SendJson(stream, "400 Bad Request", "{\"error\":\"Please enter a valid http:// or https:// download URL.\"}");
                    return;
                }
                string mode = p.ContainsKey("mode") ? p["mode"] : _activeMode;
                int conns = _defaultConnections;
                int bufKb = _defaultBufferKb;
                if (p.ContainsKey("connections")) int.TryParse(p["connections"], out conns);
                if (p.ContainsKey("bufferKb")) int.TryParse(p["bufferKb"], out bufKb);
                string customName = p.ContainsKey("fileName") ? p["fileName"] : "";

                var job = CreateDownload(url, mode, conns, bufKb, customName);
                SendJson(stream, "200 OK", "{\"ok\":true,\"id\":" + JsonUtil.Str(job.Id) + "}");
                return;
            }

            if (path == "/api/job-action" && method == "POST")
            {
                var p = JsonUtil.ParseFlatObject(body);
                string id = p.ContainsKey("id") ? p["id"] : "";
                string action = p.ContainsKey("action") ? p["action"] : "";
                DownloadJob job;
                if (!_jobs.TryGetValue(id, out job))
                {
                    SendJson(stream, "404 Not Found", "{\"error\":\"Job not found\"}");
                    return;
                }

                if (action == "pause")
                {
                    job.PauseRequested = true;
                    try { if (job.Cts != null) job.Cts.Cancel(); } catch { }
                }
                else if (action == "resume")
                {
                    if (job.Status == "paused" || job.Status == "error")
                    {
                        Task.Run(() => StartJobAsync(job, true));
                    }
                }
                else if (action == "cancel")
                {
                    job.CancelRequested = true;
                    try { if (job.Cts != null) job.Cts.Cancel(); } catch { }
                }
                else if (action == "remove")
                {
                    job.CancelRequested = true;
                    try { if (job.Cts != null) job.Cts.Cancel(); } catch { }
                    DownloadJob removed;
                    _jobs.TryRemove(id, out removed);
                    lock (_jobOrderLock) _jobOrder.Remove(id);
                }
                else if (action == "retry")
                {
                    if (job.Status == "error" || job.Status == "paused")
                        Task.Run(() => StartJobAsync(job, job.Segments.Count > 0 && job.RangeSupported));
                }

                SendJson(stream, "200 OK", "{\"ok\":true}");
                return;
            }

            if (path == "/api/settings" && method == "POST")
            {
                var p = JsonUtil.ParseFlatObject(body);
                lock (_telemetryLock)
                {
                    if (p.ContainsKey("mode"))
                    {
                        string m = p["mode"];
                        if (m == "realtime" || m == "balanced" || m == "turbo")
                        {
                            _activeMode = m;
                            if (m == "realtime") { _defaultConnections = 2; _defaultBufferKb = 256; }
                            else if (m == "balanced") { _defaultConnections = 6; _defaultBufferKb = 2048; }
                            else if (m == "turbo") { _defaultConnections = 12; _defaultBufferKb = 8192; }
                        }
                    }
                    if (p.ContainsKey("connections"))
                    {
                        int c; if (int.TryParse(p["connections"], out c)) _defaultConnections = Math.Max(1, Math.Min(16, c));
                    }
                    if (p.ContainsKey("bufferKb"))
                    {
                        int b; if (int.TryParse(p["bufferKb"], out b)) _defaultBufferKb = Math.Max(64, Math.Min(16384, b));
                    }
                    if (p.ContainsKey("baselineMbps"))
                    {
                        double bm;
                        if (double.TryParse(p["baselineMbps"], System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture, out bm) && bm >= 0)
                            _baselineMbps = bm;
                    }
                    if (p.ContainsKey("probeEnabled"))
                    {
                        _probeEnabled = p["probeEnabled"].Equals("true", StringComparison.OrdinalIgnoreCase);
                    }
                    if (p.ContainsKey("probeUrl") && IsValidHttpUrl(p["probeUrl"]))
                    {
                        _probeUrl = p["probeUrl"];
                        _probeSent = 0; _probeFailed = 0; _latencyWindow.Clear();
                    }
                }
                SendJson(stream, "200 OK", "{\"ok\":true}");
                return;
            }

            if (path == "/api/selftest" && method == "POST")
            {
                var p = JsonUtil.ParseFlatObject(body);
                int streams = 8;
                if (p.ContainsKey("streams")) int.TryParse(p["streams"], out streams);
                RunLocalSelfTest(streams);
                SendJson(stream, "200 OK", "{\"ok\":true}");
                return;
            }

            if (path == "/api/open-folder" && method == "POST")
            {
                try
                {
                    Directory.CreateDirectory(_downloadsDir);
                    Process.Start("explorer.exe", _downloadsDir);
                    SendJson(stream, "200 OK", "{\"ok\":true}");
                }
                catch (Exception ex)
                {
                    SendJson(stream, "500 Internal Server Error", "{\"error\":" + JsonUtil.Str(ex.Message) + "}");
                }
                return;
            }

            if (path == "/api/mock-file" && method == "GET")
            {
                ServeMockThrottledFile(stream, query, headers);
                return;
            }

            // Static assets
            string file = "index.html";
            string mime = "text/html; charset=utf-8";
            if (path == "/" || path == "/index.html") { file = "index.html"; mime = "text/html; charset=utf-8"; }
            else if (path == "/styles.css") { file = "styles.css"; mime = "text/css; charset=utf-8"; }
            else if (path == "/app.js") { file = "app.js"; mime = "application/javascript; charset=utf-8"; }
            else
            {
                SendJson(stream, "404 Not Found", "{\"error\":\"Not found\"}");
                return;
            }

            string fullPath = Path.Combine(_webDir, file);
            if (!File.Exists(fullPath))
            {
                SendJson(stream, "404 Not Found", "{\"error\":\"Static file missing\"}");
                return;
            }
            SendResponse(stream, "200 OK", mime, File.ReadAllBytes(fullPath));
        }

        private void ServeMockThrottledFile(NetworkStream stream, string query, Dictionary<string, string> headers)
        {
            long totalSize = 6 * 1024 * 1024;
            long capBps = 900000; // ~7.2 Mbps per single connection cap (simulates server throttling)
            foreach (var part in query.Split('&'))
            {
                var kv = part.Split('=');
                if (kv.Length == 2)
                {
                    long v;
                    if (kv[0] == "size" && long.TryParse(kv[1], out v) && v > 0 && v <= 50 * 1024 * 1024) totalSize = v;
                    if (kv[0] == "capBps" && long.TryParse(kv[1], out v) && v >= 100000 && v <= 50000000) capBps = v;
                }
            }

            long start = 0;
            long end = totalSize - 1;
            bool partial = false;
            if (headers.ContainsKey("Range"))
            {
                string rv = headers["Range"];
                if (rv.StartsWith("bytes="))
                {
                    var se = rv.Substring(6).Split('-');
                    long ps, pe;
                    if (se.Length == 2 && long.TryParse(se[0], out ps))
                    {
                        start = Math.Max(0, Math.Min(totalSize - 1, ps));
                        if (long.TryParse(se[1], out pe)) end = Math.Max(start, Math.Min(totalSize - 1, pe));
                        partial = true;
                    }
                }
            }

            long length = end - start + 1;
            string statusLine = partial ? "206 Partial Content" : "200 OK";
            var hdr = new StringBuilder();
            hdr.AppendFormat("HTTP/1.1 {0}\r\n", statusLine);
            hdr.Append("Content-Type: application/octet-stream\r\n");
            hdr.Append("Accept-Ranges: bytes\r\n");
            hdr.AppendFormat("Content-Length: {0}\r\n", length);
            if (partial) hdr.AppendFormat("Content-Range: bytes {0}-{1}/{2}\r\n", start, end, totalSize);
            hdr.Append("Content-Disposition: attachment; filename=\"valyrianboost-test-file.bin\"\r\n");
            hdr.Append("Connection: close\r\n\r\n");
            byte[] hb = Encoding.ASCII.GetBytes(hdr.ToString());
            stream.Write(hb, 0, hb.Length);

            var chunk = new byte[32 * 1024];
            for (int i = 0; i < chunk.Length; i++) chunk[i] = (byte)(i & 0xFF);
            long sent = 0;
            var sw = Stopwatch.StartNew();
            while (sent < length && _running)
            {
                int toSend = (int)Math.Min(chunk.Length, length - sent);
                stream.Write(chunk, 0, toSend);
                sent += toSend;

                // Simulated server per-connection cap + mild network jitter
                double expectedSec = sent / (double)capBps;
                double waitMs = (expectedSec - sw.Elapsed.TotalSeconds) * 1000.0;
                if (waitMs > 4)
                {
                    int jitter;
                    lock (_rng) jitter = _rng.Next(-5, 12);
                    int sleep = Math.Max(1, (int)waitMs + jitter);
                    Thread.Sleep(Math.Min(sleep, 120));
                }
            }
        }

        private string BuildStateJson()
        {
            var sb = new StringBuilder(4096);
            sb.Append("{");
            lock (_telemetryLock)
            {
                sb.AppendFormat("\"mode\":{0},", JsonUtil.Str(_activeMode));
                sb.AppendFormat("\"connections\":{0},", _defaultConnections);
                sb.AppendFormat("\"bufferKb\":{0},", _defaultBufferKb);
                sb.AppendFormat("\"baselineMbps\":{0},", JsonUtil.Num(_baselineMbps));
                sb.AppendFormat("\"downloadsDir\":{0},", JsonUtil.Str(_downloadsDir));
                sb.AppendFormat("\"currentRawMbps\":{0},", JsonUtil.Num(_currentRawMbps));
                sb.AppendFormat("\"currentSmoothMbps\":{0},", JsonUtil.Num(_currentSmoothMbps));
                sb.AppendFormat("\"totalBufferedMb\":{0},", JsonUtil.Num(_totalBufferedMb));
                sb.AppendFormat("\"activeStreams\":{0},", _activeStreamCount);
                sb.AppendFormat("\"probe\":{{\"enabled\":{0},\"url\":{1},\"status\":{2},\"latencyMs\":{3},\"jitterMs\":{4},\"lossPercent\":{5},\"stabilityScore\":{6},\"sent\":{7},\"failed\":{8}}},",
                    _probeEnabled ? "true" : "false",
                    JsonUtil.Str(_probeUrl),
                    JsonUtil.Str(_probeStatus),
                    JsonUtil.Num(_lastLatencyMs),
                    JsonUtil.Num(_jitterMs),
                    JsonUtil.Num(_lossPercent),
                    JsonUtil.Num(_stabilityScore),
                    _probeSent,
                    _probeFailed);

                sb.Append("\"history\":[");
                int hi = 0;
                foreach (var h in _history)
                {
                    if (hi++ > 0) sb.Append(",");
                    sb.AppendFormat("{{\"t\":{0},\"raw\":{1},\"smooth\":{2},\"buf\":{3},\"s\":{4}}}",
                        h.T, JsonUtil.Num(h.RawMbps), JsonUtil.Num(h.SmoothMbps), JsonUtil.Num(h.BufferMb), h.ActiveStreams);
                }
                sb.Append("],");
            }

            lock (_benchLock)
            {
                sb.AppendFormat("\"bench\":{{\"status\":{0},\"singleMbps\":{1},\"multiMbps\":{2},\"streams\":{3},\"speedup\":{4},\"note\":{5}}},",
                    JsonUtil.Str(_benchStatus),
                    JsonUtil.Num(_benchSingleMbps),
                    JsonUtil.Num(_benchMultiMbps),
                    _benchStreams,
                    JsonUtil.Num(_benchSpeedup),
                    JsonUtil.Str(_benchNote));
            }

            List<string> ids;
            lock (_jobOrderLock) ids = new List<string>(_jobOrder);

            sb.Append("\"jobs\":[");
            int ji = 0;
            foreach (var id in ids)
            {
                DownloadJob job;
                if (!_jobs.TryGetValue(id, out job)) continue;
                if (ji++ > 0) sb.Append(",");
                sb.Append("{");
                sb.AppendFormat("\"id\":{0},\"url\":{1},\"fileName\":{2},\"mode\":{3},",
                    JsonUtil.Str(job.Id), JsonUtil.Str(job.Url), JsonUtil.Str(job.FileName), JsonUtil.Str(job.Mode));
                sb.AppendFormat("\"connections\":{0},\"bufferKb\":{1},\"rangeSupported\":{2},",
                    job.Connections, job.BufferKb, job.RangeSupported ? "true" : "false");
                sb.AppendFormat("\"totalBytes\":{0},\"downloadedBytes\":{1},\"flushedBytes\":{2},\"bufferedBytes\":{3},",
                    job.TotalBytes, job.DownloadedBytes, job.FlushedBytes, job.BufferedBytes);
                sb.AppendFormat("\"rawSpeedBps\":{0},\"smoothedSpeedBps\":{1},\"peakSpeedBps\":{2},\"etaSeconds\":{3},",
                    JsonUtil.Num(job.RawSpeedBps), JsonUtil.Num(job.SmoothedSpeedBps), JsonUtil.Num(job.PeakSpeedBps), JsonUtil.Num(job.EtaSeconds));
                sb.AppendFormat("\"retries\":{0},\"status\":{1},\"error\":{2},\"createdAt\":{3},\"elapsedSeconds\":{4},",
                    job.TotalRetries, JsonUtil.Str(job.Status), JsonUtil.Str(job.ErrorMessage), JsonUtil.Str(job.CreatedAt), JsonUtil.Num(job.ElapsedSeconds));
                sb.Append("\"segments\":[");
                SegmentState[] segSnap;
                lock (job.SegmentsLock) segSnap = job.Segments.ToArray();
                for (int si = 0; si < segSnap.Length; si++)
                {
                    var seg = segSnap[si];
                    if (si > 0) sb.Append(",");
                    sb.AppendFormat("{{\"i\":{0},\"len\":{1},\"dl\":{2},\"fl\":{3},\"bf\":{4},\"bps\":{5},\"r\":{6},\"st\":{7}}}",
                        seg.Index, seg.TotalLength, Interlocked.Read(ref seg.Downloaded), Interlocked.Read(ref seg.FlushedBytes),
                        Interlocked.Read(ref seg.BufferedBytes), JsonUtil.Num(seg.SpeedBps), seg.Retries, JsonUtil.Str(seg.Status));
                }
                sb.Append("]}");
            }
            sb.Append("]}");
            return sb.ToString();
        }

        private static void SendJson(NetworkStream stream, string status, string json)
        {
            SendResponse(stream, status, "application/json; charset=utf-8", Encoding.UTF8.GetBytes(json));
        }

        private static void SendResponse(NetworkStream stream, string status, string contentType, byte[] body)
        {
            var hdr = new StringBuilder();
            hdr.AppendFormat("HTTP/1.1 {0}\r\n", status);
            hdr.AppendFormat("Content-Type: {0}\r\n", contentType);
            hdr.AppendFormat("Content-Length: {0}\r\n", body.Length);
            hdr.Append("Cache-Control: no-store\r\n");
            hdr.Append("X-Content-Type-Options: nosniff\r\n");
            hdr.Append("Connection: close\r\n\r\n");
            byte[] hb = Encoding.ASCII.GetBytes(hdr.ToString());
            stream.Write(hb, 0, hb.Length);
            if (body.Length > 0) stream.Write(body, 0, body.Length);
        }
    }
}
"@

Add-Type -TypeDefinition $csharpSource -ReferencedAssemblies "System.Net.Http", "System.Core"

$rootDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$webDir = Join-Path $rootDir "web"
$downloadsDir = Join-Path $rootDir "downloads"

$engine = New-Object ValyrianBoost.Engine($webDir, $downloadsDir, $Port)

Write-Host ""
Write-Host "  ===================================================" -ForegroundColor Cyan
Write-Host "   ValyrianBoost - Multi-Stream Download Accelerator" -ForegroundColor White
Write-Host "  ===================================================" -ForegroundColor Cyan
Write-Host "   Dashboard : http://127.0.0.1:$Port" -ForegroundColor Green
Write-Host "   Downloads : $downloadsDir" -ForegroundColor Yellow
Write-Host "   Press Ctrl+C to stop." -ForegroundColor DarkGray
Write-Host ""

if (-not $NoBrowser) {
    Start-Process "http://127.0.0.1:$Port" | Out-Null
}

try {
    $engine.Start()
}
finally {
    $engine.Stop()
}
