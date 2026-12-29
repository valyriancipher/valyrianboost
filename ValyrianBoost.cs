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
using System.Drawing;
using System.Drawing.Drawing2D;
using System.Windows.Forms;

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

            byte[] payload = EmbeddedAssets.Get(file);
            if (payload == null)
            {
                SendJson(stream, "404 Not Found", "{\"error\":\"Static file missing\"}");
                return;
            }
            SendResponse(stream, "200 OK", mime, payload);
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

    internal static class EmbeddedAssets
    {
        private static readonly byte[] IndexHtml = Convert.FromBase64String("PCFET0NUWVBFIGh0bWw+CjxodG1sIGxhbmc9ImVuIj4KPGhlYWQ+CiAgPG1ldGEgY2hhcnNldD0iVVRGLTgiIC8+CiAgPG1ldGEgbmFtZT0idmlld3BvcnQiIGNvbnRlbnQ9IndpZHRoPWRldmljZS13aWR0aCwgaW5pdGlhbC1zY2FsZT0xLjAiIC8+CiAgPHRpdGxlPlZhbHlyaWFuQm9vc3Qg4oCUIE11bHRpLVN0cmVhbSBEb3dubG9hZCBBY2NlbGVyYXRvcjwvdGl0bGU+CiAgPGxpbmsgcmVsPSJzdHlsZXNoZWV0IiBocmVmPSJzdHlsZXMuY3NzIiAvPgo8L2hlYWQ+Cjxib2R5PgogIDxkaXYgY2xhc3M9ImFwcC1zaGVsbCI+CiAgICA8aGVhZGVyIGNsYXNzPSJ0b3BiYXIiPgogICAgICA8ZGl2IGNsYXNzPSJicmFuZCI+CiAgICAgICAgPGRpdiBjbGFzcz0ibG9nby1tYXJrIiBhcmlhLWhpZGRlbj0idHJ1ZSI+CiAgICAgICAgICA8c3ZnIHdpZHRoPSIyNCIgaGVpZ2h0PSIyNCIgdmlld0JveD0iMCAwIDI0IDI0IiBmaWxsPSJub25lIj4KICAgICAgICAgICAgPHBhdGggZD0iTTUgNkwxMiAxOUwxOSA2IiBzdHJva2U9IiMxMGI5ODEiIHN0cm9rZS13aWR0aD0iMi44IiBzdHJva2UtbGluZWNhcD0icm91bmQiIHN0cm9rZS1saW5lam9pbj0icm91bmQiLz4KICAgICAgICAgIDwvc3ZnPgogICAgICAgIDwvZGl2PgogICAgICAgIDxkaXY+CiAgICAgICAgICA8aDE+VmFseXJpYW5Cb29zdDwvaDE+CiAgICAgICAgICA8cCBjbGFzcz0ic3VidGl0bGUiPk11bHRpLVN0cmVhbSBEb3dubG9hZCBBY2NlbGVyYXRvciAmYW1wOyBMaW5rIFN0YWJpbGl6ZXI8L3A+CiAgICAgICAgPC9kaXY+CiAgICAgIDwvZGl2PgoKICAgICAgPGRpdiBjbGFzcz0idG9wYmFyLWFjdGlvbnMiPgogICAgICAgIDxkaXYgaWQ9ImNvbm5QaWxsIiBjbGFzcz0ic3RhdHVzLXBpbGwgb25saW5lIj4KICAgICAgICAgIDxzcGFuIGNsYXNzPSJkb3QiPjwvc3Bhbj4KICAgICAgICAgIDxzcGFuIGlkPSJjb25uVGV4dCI+RW5naW5lIENvbm5lY3RlZDwvc3Bhbj4KICAgICAgICA8L2Rpdj4KICAgICAgICA8YnV0dG9uIGlkPSJvcGVuRm9sZGVyQnRuIiBjbGFzcz0iYnRuIGJ0bi1naG9zdCIgdHlwZT0iYnV0dG9uIj5PcGVuIERvd25sb2FkcyBGb2xkZXI8L2J1dHRvbj4KICAgICAgICA8YSBjbGFzcz0iYnRuIGJ0bi1jb2ZmZWUiIGhyZWY9Imh0dHBzOi8vd3d3LmJ1eW1lYWNvZmZlZS5jb20vdmFseXJpYW5jaXBoZXIiIHRhcmdldD0iX2JsYW5rIiByZWw9Im5vb3BlbmVyIj7imJUgQnV5IE1lIGEgQ29mZmVlPC9hPgogICAgICA8L2Rpdj4KICAgIDwvaGVhZGVyPgoKICAgIDxzZWN0aW9uIGNsYXNzPSJoZXJvLWdyaWQiPgogICAgICA8ZGl2IGNsYXNzPSJjYXJkIGtwaS1jYXJkIGFjY2VudC1lbWVyYWxkIj4KICAgICAgICA8c3BhbiBjbGFzcz0ia3BpLWxhYmVsIj5TdGFiaWxpemVkIFNwZWVkPC9zcGFuPgogICAgICAgIDxkaXYgY2xhc3M9ImtwaS12YWx1ZSBtb25vIj48c3BhbiBpZD0ia3BpU21vb3RoIj4wLjA8L3NwYW4+IDxzbWFsbD5NYnBzPC9zbWFsbD48L2Rpdj4KICAgICAgICA8c3BhbiBjbGFzcz0ia3BpLXN1YiBtb25vIj5SYXc6IDxzcGFuIGlkPSJrcGlSYXciPjAuMDwvc3Bhbj4gTWJwczwvc3Bhbj4KICAgICAgPC9kaXY+CgogICAgICA8ZGl2IGNsYXNzPSJjYXJkIGtwaS1jYXJkIGFjY2VudC1jeWFuIj4KICAgICAgICA8c3BhbiBjbGFzcz0ia3BpLWxhYmVsIj5TdGFiaWxpdHkgU2NvcmU8L3NwYW4+CiAgICAgICAgPGRpdiBjbGFzcz0ia3BpLXZhbHVlIG1vbm8iPjxzcGFuIGlkPSJrcGlTY29yZSI+MTAwPC9zcGFuPiA8c21hbGw+LyAxMDA8L3NtYWxsPjwvZGl2PgogICAgICAgIDxzcGFuIGNsYXNzPSJrcGktc3ViIG1vbm8iIGlkPSJrcGlQcm9iZU1ldGEiPkxhdGVuY3kg4oCUIMK3IEppdHRlciDigJQ8L3NwYW4+CiAgICAgIDwvZGl2PgoKICAgICAgPGRpdiBjbGFzcz0iY2FyZCBrcGktY2FyZCBhY2NlbnQtdmlvbGV0Ij4KICAgICAgICA8c3BhbiBjbGFzcz0ia3BpLWxhYmVsIj5SQU0gV3JpdGUgQnVmZmVyPC9zcGFuPgogICAgICAgIDxkaXYgY2xhc3M9ImtwaS12YWx1ZSBtb25vIj48c3BhbiBpZD0ia3BpQnVmZmVyIj4wLjAwPC9zcGFuPiA8c21hbGw+TUI8L3NtYWxsPjwvZGl2PgogICAgICAgIDxzcGFuIGNsYXNzPSJrcGktc3ViIG1vbm8iPjxzcGFuIGlkPSJrcGlTdHJlYW1zIj4wPC9zcGFuPiBhY3RpdmUgc3RyZWFtczwvc3Bhbj4KICAgICAgPC9kaXY+CgogICAgICA8ZGl2IGNsYXNzPSJjYXJkIGtwaS1jYXJkIGFjY2VudC1hbWJlciI+CiAgICAgICAgPHNwYW4gY2xhc3M9ImtwaS1sYWJlbCI+QmFzZWxpbmUgQ29tcGFyaXNvbjwvc3Bhbj4KICAgICAgICA8ZGl2IGNsYXNzPSJrcGktdmFsdWUgbW9ubyI+PHNwYW4gaWQ9ImtwaUdhaW4iPuKAlDwvc3Bhbj48L2Rpdj4KICAgICAgICA8c3BhbiBjbGFzcz0ia3BpLXN1YiI+CiAgICAgICAgICA8c3BhbiBpZD0ia3BpQmFzZWxpbmVUZXh0Ij5PcmlnaW5hbDogTm90IHNldDwvc3Bhbj4KICAgICAgICAgIDxidXR0b24gaWQ9InNldEJhc2VsaW5lQnRuIiBjbGFzcz0ibGluay1idG4iIHR5cGU9ImJ1dHRvbiI+U2V0PC9idXR0b24+CiAgICAgICAgPC9zcGFuPgogICAgICA8L2Rpdj4KICAgIDwvc2VjdGlvbj4KCiAgICA8c2VjdGlvbiBjbGFzcz0ibWFpbi1ncmlkIj4KICAgICAgPGRpdiBjbGFzcz0iY2FyZCBjaGFydC1jYXJkIj4KICAgICAgICA8ZGl2IGNsYXNzPSJjYXJkLWhlYWQiPgogICAgICAgICAgPGRpdj4KICAgICAgICAgICAgPGgyPkxpdmUgVGhyb3VnaHB1dCAmYW1wOyBTdGFiaWxpemVyIEN1cnZlPC9oMj4KICAgICAgICAgICAgPHAgY2xhc3M9Im11dGVkIj5SYXcgYnVyc3RzIHZzLiBzbW9vdGhlZCBzdXN0YWluZWQgdGhyb3VnaHB1dCAmYW1wOyB5b3VyIGJhc2VsaW5lIHNwZWVkPC9wPgogICAgICAgICAgPC9kaXY+CiAgICAgICAgICA8ZGl2IGNsYXNzPSJsZWdlbmQiPgogICAgICAgICAgICA8c3BhbiBjbGFzcz0ibGVnLWl0ZW0iPjxpIGNsYXNzPSJzdyBzdy1yYXciPjwvaT5SYXc8L3NwYW4+CiAgICAgICAgICAgIDxzcGFuIGNsYXNzPSJsZWctaXRlbSI+PGkgY2xhc3M9InN3IHN3LXNtb290aCI+PC9pPlN0YWJpbGl6ZWQ8L3NwYW4+CiAgICAgICAgICAgIDxzcGFuIGNsYXNzPSJsZWctaXRlbSI+PGkgY2xhc3M9InN3IHN3LWJhc2UiPjwvaT5CYXNlbGluZTwvc3Bhbj4KICAgICAgICAgIDwvZGl2PgogICAgICAgIDwvZGl2PgogICAgICAgIDxkaXYgY2xhc3M9ImNhbnZhcy13cmFwIj4KICAgICAgICAgIDxjYW52YXMgaWQ9InNwZWVkQ2hhcnQiPjwvY2FudmFzPgogICAgICAgIDwvZGl2PgogICAgICA8L2Rpdj4KCiAgICAgIDxkaXYgY2xhc3M9ImNhcmQgY29udHJvbC1jYXJkIj4KICAgICAgICA8ZGl2IGNsYXNzPSJjYXJkLWhlYWQiPgogICAgICAgICAgPGgyPlN0YWJpbGl6ZXIgTW9kZTwvaDI+CiAgICAgICAgICA8c3BhbiBjbGFzcz0ibXV0ZWQgc21hbGwiPlR1bmUgc3BlZWQgdnMuIGxhdGVuY3k8L3NwYW4+CiAgICAgICAgPC9kaXY+CgogICAgICAgIDxkaXYgY2xhc3M9Im1vZGUtZ3JpZCIgcm9sZT0iZ3JvdXAiIGFyaWEtbGFiZWw9IlN0YWJpbGl6ZXIgTW9kZSI+CiAgICAgICAgICA8YnV0dG9uIGNsYXNzPSJtb2RlLWJ0biIgZGF0YS1tb2RlPSJyZWFsdGltZSIgdHlwZT0iYnV0dG9uIj4KICAgICAgICAgICAgPHN0cm9uZz5SZWFsLVRpbWU8L3N0cm9uZz4KICAgICAgICAgICAgPHNwYW4+MiBzdHJlYW1zIMK3IDI1NiBLQiBidWY8L3NwYW4+CiAgICAgICAgICAgIDxzbWFsbD5CZXN0IGZvciBjYWxscyAmYW1wOyBnYW1pbmc8L3NtYWxsPgogICAgICAgICAgPC9idXR0b24+CiAgICAgICAgICA8YnV0dG9uIGNsYXNzPSJtb2RlLWJ0biBhY3RpdmUiIGRhdGEtbW9kZT0iYmFsYW5jZWQiIHR5cGU9ImJ1dHRvbiI+CiAgICAgICAgICAgIDxzdHJvbmc+QmFsYW5jZWQ8L3N0cm9uZz4KICAgICAgICAgICAgPHNwYW4+NiBzdHJlYW1zIMK3IDIgTUIgYnVmPC9zcGFuPgogICAgICAgICAgICA8c21hbGw+U21vb3RoICZhbXA7IGZhc3QgYnJvd3Npbmc8L3NtYWxsPgogICAgICAgICAgPC9idXR0b24+CiAgICAgICAgICA8YnV0dG9uIGNsYXNzPSJtb2RlLWJ0biIgZGF0YS1tb2RlPSJ0dXJibyIgdHlwZT0iYnV0dG9uIj4KICAgICAgICAgICAgPHN0cm9uZz5NYXggQnVyc3Q8L3N0cm9uZz4KICAgICAgICAgICAgPHNwYW4+MTIgc3RyZWFtcyDCtyA4IE1CIGJ1Zjwvc3Bhbj4KICAgICAgICAgICAgPHNtYWxsPkZ1bGwgZG93bmxvYWQgc2F0dXJhdGlvbjwvc21hbGw+CiAgICAgICAgICA8L2J1dHRvbj4KICAgICAgICA8L2Rpdj4KCiAgICAgICAgPGRpdiBjbGFzcz0ic2xpZGVyLWdyb3VwIj4KICAgICAgICAgIDxkaXYgY2xhc3M9InNsaWRlci1yb3ciPgogICAgICAgICAgICA8bGFiZWwgZm9yPSJjb25uU2xpZGVyIj5QYXJhbGxlbCBTdHJlYW1zIChSYW5nZSBDb25uZWN0aW9ucyk8L2xhYmVsPgogICAgICAgICAgICA8c3BhbiBjbGFzcz0ibW9ubyBiYWRnZSIgaWQ9ImNvbm5TbGlkZXJWYWwiPjYgc3RyZWFtczwvc3Bhbj4KICAgICAgICAgIDwvZGl2PgogICAgICAgICAgPGlucHV0IGlkPSJjb25uU2xpZGVyIiB0eXBlPSJyYW5nZSIgbWluPSIxIiBtYXg9IjE2IiBzdGVwPSIxIiB2YWx1ZT0iNiIgLz4KICAgICAgICA8L2Rpdj4KCiAgICAgICAgPGRpdiBjbGFzcz0ic2xpZGVyLWdyb3VwIj4KICAgICAgICAgIDxkaXYgY2xhc3M9InNsaWRlci1yb3ciPgogICAgICAgICAgICA8bGFiZWwgZm9yPSJidWZTbGlkZXIiPlJBTSBXcml0ZSBCdWZmZXIgKFNtb290aGVyIEZsdXNoKTwvbGFiZWw+CiAgICAgICAgICAgIDxzcGFuIGNsYXNzPSJtb25vIGJhZGdlIiBpZD0iYnVmU2xpZGVyVmFsIj4yLjAgTUI8L3NwYW4+CiAgICAgICAgICA8L2Rpdj4KICAgICAgICAgIDxpbnB1dCBpZD0iYnVmU2xpZGVyIiB0eXBlPSJyYW5nZSIgbWluPSIyNTYiIG1heD0iMTYzODQiIHN0ZXA9IjI1NiIgdmFsdWU9IjIwNDgiIC8+CiAgICAgICAgPC9kaXY+CgogICAgICAgIDxkaXYgY2xhc3M9InByb2JlLXJvdyI+CiAgICAgICAgICA8ZGl2PgogICAgICAgICAgICA8c3Ryb25nIGNsYXNzPSJzbWFsbCI+TGl2ZSBMaW5rIEhlYWx0aCBQcm9iZTwvc3Ryb25nPgogICAgICAgICAgICA8ZGl2IGNsYXNzPSJtdXRlZCB4cyBtb25vIiBpZD0icHJvYmVEZXRhaWwiPkxvc3MgMC4wJSDCtyAwLzAgcHJvYmVzPC9kaXY+CiAgICAgICAgICA8L2Rpdj4KICAgICAgICAgIDxsYWJlbCBjbGFzcz0ic3dpdGNoIiB0aXRsZT0iVG9nZ2xlIGxpdmUgbGF0ZW5jeSBwcm9iZSI+CiAgICAgICAgICAgIDxpbnB1dCBpZD0icHJvYmVUb2dnbGUiIHR5cGU9ImNoZWNrYm94IiBjaGVja2VkIC8+CiAgICAgICAgICAgIDxzcGFuIGNsYXNzPSJzbGlkZXItdG9nZ2xlIj48L3NwYW4+CiAgICAgICAgICA8L2xhYmVsPgogICAgICAgIDwvZGl2PgogICAgICA8L2Rpdj4KICAgIDwvc2VjdGlvbj4KCiAgICA8c2VjdGlvbiBjbGFzcz0iY2FyZCBkb3dubG9hZGVyLWNhcmQiPgogICAgICA8ZGl2IGNsYXNzPSJjYXJkLWhlYWQiPgogICAgICAgIDxkaXY+CiAgICAgICAgICA8aDI+QWNjZWxlcmF0ZWQgRmlsZSBEb3dubG9hZDwvaDI+CiAgICAgICAgICA8cCBjbGFzcz0ibXV0ZWQiPlNwbGl0cyBhbnkgZGlyZWN0IEhUVFAvSFRUUFMgZmlsZSBpbnRvIHBhcmFsbGVsIFJhbmdlIHN0cmVhbXMgd2l0aCBSQU0gYnVmZmVyaW5nICZhbXA7IGF1dG8tcmVzdW1lIHJldHJpZXM8L3A+CiAgICAgICAgPC9kaXY+CiAgICAgICAgPGJ1dHRvbiBpZD0ic2VsZlRlc3RCdG4iIGNsYXNzPSJidG4gYnRuLXNlY29uZGFyeSIgdHlwZT0iYnV0dG9uIj5SdW4gMcOXIHZzIE7DlyBCZW5jaG1hcms8L2J1dHRvbj4KICAgICAgPC9kaXY+CgogICAgICA8Zm9ybSBpZD0iZG93bmxvYWRGb3JtIiBjbGFzcz0iZGwtZm9ybSI+CiAgICAgICAgPGlucHV0IGlkPSJ1cmxJbnB1dCIgdHlwZT0idXJsIiBwbGFjZWhvbGRlcj0iUGFzdGUgZGlyZWN0IGRvd25sb2FkIFVSTCAoaHR0cHM6Ly9leGFtcGxlLmNvbS9maWxlLnppcCkiIHJlcXVpcmVkIC8+CiAgICAgICAgPGlucHV0IGlkPSJuYW1lSW5wdXQiIHR5cGU9InRleHQiIHBsYWNlaG9sZGVyPSJPcHRpb25hbCBmaWxlbmFtZSIgY2xhc3M9Im5hbWUtaW5wdXQiIC8+CiAgICAgICAgPGJ1dHRvbiBpZD0ic3RhcnREbEJ0biIgY2xhc3M9ImJ0biBidG4tcHJpbWFyeSIgdHlwZT0ic3VibWl0Ij5BY2NlbGVyYXRlIERvd25sb2FkPC9idXR0b24+CiAgICAgIDwvZm9ybT4KCiAgICAgIDxkaXYgaWQ9ImZvcm1FcnJvciIgY2xhc3M9ImlubGluZS1lcnJvciIgaGlkZGVuPjwvZGl2PgoKICAgICAgPGRpdiBpZD0iYmVuY2hCb3giIGNsYXNzPSJiZW5jaC1ib3giIGhpZGRlbj4KICAgICAgICA8ZGl2IGNsYXNzPSJiZW5jaC1oZWFkIj4KICAgICAgICAgIDxzdHJvbmc+TG9jYWwgTG9vcGJhY2sgTXVsdGktU3RyZWFtIEJlbmNobWFyazwvc3Ryb25nPgogICAgICAgICAgPHNwYW4gaWQ9ImJlbmNoQmFkZ2UiIGNsYXNzPSJiYWRnZSBtb25vIj5SdW5uaW5nPC9zcGFuPgogICAgICAgIDwvZGl2PgogICAgICAgIDxkaXYgY2xhc3M9ImJlbmNoLWJhcnMiPgogICAgICAgICAgPGRpdiBjbGFzcz0iYmVuY2gtcm93Ij4KICAgICAgICAgICAgPHNwYW4gY2xhc3M9ImJlbmNoLWxhYmVsIj4xIFN0cmVhbSAobm9ybWFsKTwvc3Bhbj4KICAgICAgICAgICAgPGRpdiBjbGFzcz0iYmVuY2gtdHJhY2siPjxkaXYgaWQ9ImJlbmNoQmFyMSIgY2xhc3M9ImJlbmNoLWZpbGwgc2luZ2xlIj48L2Rpdj48L2Rpdj4KICAgICAgICAgICAgPHNwYW4gaWQ9ImJlbmNoVmFsMSIgY2xhc3M9Im1vbm8gYmVuY2gtbnVtIj4wLjAgTWJwczwvc3Bhbj4KICAgICAgICAgIDwvZGl2PgogICAgICAgICAgPGRpdiBjbGFzcz0iYmVuY2gtcm93Ij4KICAgICAgICAgICAgPHNwYW4gY2xhc3M9ImJlbmNoLWxhYmVsIiBpZD0iYmVuY2hMYWJlbE4iPjggU3RyZWFtcyAoVmFseXJpYW5Cb29zdCk8L3NwYW4+CiAgICAgICAgICAgIDxkaXYgY2xhc3M9ImJlbmNoLXRyYWNrIj48ZGl2IGlkPSJiZW5jaEJhck4iIGNsYXNzPSJiZW5jaC1maWxsIG11bHRpIj48L2Rpdj48L2Rpdj4KICAgICAgICAgICAgPHNwYW4gaWQ9ImJlbmNoVmFsTiIgY2xhc3M9Im1vbm8gYmVuY2gtbnVtIj4wLjAgTWJwczwvc3Bhbj4KICAgICAgICAgIDwvZGl2PgogICAgICAgIDwvZGl2PgogICAgICAgIDxwIGlkPSJiZW5jaE5vdGUiIGNsYXNzPSJtdXRlZCB4cyI+PC9wPgogICAgICA8L2Rpdj4KCiAgICAgIDxkaXYgaWQ9ImpvYnNMaXN0IiBjbGFzcz0iam9icy1saXN0Ij4KICAgICAgICA8ZGl2IGNsYXNzPSJlbXB0eS1zdGF0ZSI+CiAgICAgICAgICA8cD5ObyBkb3dubG9hZHMgeWV0LjwvcD4KICAgICAgICAgIDxzcGFuIGNsYXNzPSJtdXRlZCB4cyI+UGFzdGUgYSBkaXJlY3QgZmlsZSBVUkwgYWJvdmUsIG9yIGNsaWNrIDxzdHJvbmc+UnVuIDHDlyB2cyBOw5cgQmVuY2htYXJrPC9zdHJvbmc+IHRvIHNlZSBwYXJhbGxlbCBjaHVuayBhY2NlbGVyYXRpb24gaW4gYWN0aW9uIG9mZmxpbmUuPC9zcGFuPgogICAgICAgIDwvZGl2PgogICAgICA8L2Rpdj4KICAgIDwvc2VjdGlvbj4KCiAgICA8ZGV0YWlscyBjbGFzcz0iY2FyZCBpbmZvLWNhcmQiPgogICAgICA8c3VtbWFyeT5Ib3cgVmFseXJpYW5Cb29zdCBpbmNyZWFzZXMgZG93bmxvYWQgc3BlZWQgKGFuZCB3aGF0IGl0IGNhbid0IGNoYW5nZSk8L3N1bW1hcnk+CiAgICAgIDxkaXYgY2xhc3M9ImluZm8tYm9keSI+CiAgICAgICAgPHA+PHN0cm9uZz5XaGVyZSBpdCBtYWtlcyBkb3dubG9hZHMgZ2VudWluZWx5IGZhc3Rlcjo8L3N0cm9uZz4gTWFueSB3ZWJzaXRlcyBsaW1pdCBlYWNoIHNpbmdsZSBicm93c2VyIGNvbm5lY3Rpb24gb3Igc2xvdyBkb3duIG9uIGhpZ2gtbGF0ZW5jeS9sb3NzeSBuZXR3b3Jrcy4gVmFseXJpYW5Cb29zdCB1bmxvY2tzIHBhcmFsbGVsIEhUVFAgPGNvZGU+UmFuZ2U8L2NvZGU+IHN0cmVhbXMgKDHigJMxNiBjb25uZWN0aW9ucyksIGtlZXBzIGNodW5rcyBpbiBhIHNtb290aCBSQU0gd3JpdGUgYnVmZmVyIGJlZm9yZSBmbHVzaGluZyB0byBkaXNrLCBhbmQgYXV0by1yZXN1bWVzIGRyb3BwZWQgc2VnbWVudHMgZnJvbSB0aGUgZXhhY3QgYnl0ZSBpbnN0ZWFkIG9mIHJlc3RhcnRpbmcuPC9wPgogICAgICAgIDxwPjxzdHJvbmc+UGh5c2ljYWwgbGltaXQgdG8ga25vdzo8L3N0cm9uZz4gTm8gbGFwdG9wIGFwcCBjYW4gcHVzaCB0b3RhbCBzcGVlZCBhYm92ZSB5b3VyIElTUC9tb2JpbGUgY2FycmllcidzIHJlYWwgbWF4aW11bSBiYW5kd2lkdGguIEJ1ZmZlcmluZyBzbW9vdGhzIHVuZXZlbiBzcGVlZHMgYW5kIHByZXZlbnRzIGRpc2sgc3RhbGxz4oCUaXQgZG9lc24ndCBpbnZlbnQgZXh0cmEgSVNQIGJhbmR3aWR0aC4gV2hlbmV2ZXIgYSBzZXJ2ZXIgY2FwcyBzaW5nbGUtc3RyZWFtIHNwZWVkIGJlbG93IHlvdXIgSVNQIGNlaWxpbmcsIFZhbHlyaWFuQm9vc3QgaGVscHMgY2xvc2UgdGhhdCBnYXAuPC9wPgogICAgICAgIDxwIGNsYXNzPSJtb25vIHhzIG11dGVkIj5Eb3dubG9hZHMgc2F2ZWQgdG86IDxzcGFuIGlkPSJkb3dubG9hZHNEaXJUZXh0Ij7igJQ8L3NwYW4+PC9wPgogICAgICA8L2Rpdj4KICAgIDwvZGV0YWlscz4KICA8L2Rpdj4KCiAgPHNjcmlwdCBzcmM9ImFwcC5qcyI+PC9zY3JpcHQ+CjwvYm9keT4KPC9odG1sPgo=");
        private static readonly byte[] AppJs = Convert.FromBase64String("Y29uc3QgJCA9IChpZCkgPT4gZG9jdW1lbnQuZ2V0RWxlbWVudEJ5SWQoaWQpOwoKbGV0IGxhdGVzdFN0YXRlID0gbnVsbDsKbGV0IHNsaWRlclN5bmNQYXVzZWRVbnRpbCA9IDA7CgpmdW5jdGlvbiBmb3JtYXRCeXRlcyhieXRlcykgewogIGlmICghYnl0ZXMgfHwgYnl0ZXMgPD0gMCkgcmV0dXJuICcwIEInOwogIGNvbnN0IHVuaXRzID0gWydCJywgJ0tCJywgJ01CJywgJ0dCJywgJ1RCJ107CiAgbGV0IGkgPSAwOwogIGxldCB2ID0gYnl0ZXM7CiAgd2hpbGUgKHYgPj0gMTAyNCAmJiBpIDwgdW5pdHMubGVuZ3RoIC0gMSkgeyB2IC89IDEwMjQ7IGkrKzsgfQogIHJldHVybiB2LnRvRml4ZWQoaSA9PT0gMCA/IDAgOiAodiA+PSAxMDAgPyAxIDogMikpICsgJyAnICsgdW5pdHNbaV07Cn0KCmZ1bmN0aW9uIGZvcm1hdFNwZWVkKGJwcykgewogIGlmICghYnBzIHx8IGJwcyA8PSAwKSByZXR1cm4gJzAgS0Ivcyc7CiAgY29uc3QgbWJwcyA9IChicHMgKiA4KSAvIDFlNjsKICBpZiAobWJwcyA+PSAxKSByZXR1cm4gbWJwcy50b0ZpeGVkKDIpICsgJyBNYnBzJzsKICByZXR1cm4gKGJwcyAvIDEwMjQpLnRvRml4ZWQoMSkgKyAnIEtCL3MnOwp9CgpmdW5jdGlvbiBmb3JtYXRFdGEoc2VjKSB7CiAgaWYgKCFzZWMgfHwgIWlzRmluaXRlKHNlYykgfHwgc2VjIDw9IDApIHJldHVybiAn4oCUJzsKICBjb25zdCBzID0gTWF0aC5yb3VuZChzZWMpOwogIGlmIChzIDwgNjApIHJldHVybiBgJHtzfXNgOwogIGNvbnN0IG0gPSBNYXRoLmZsb29yKHMgLyA2MCk7CiAgaWYgKG0gPCA2MCkgcmV0dXJuIGAke219bSAke3MgJSA2MH1zYDsKICByZXR1cm4gYCR7TWF0aC5mbG9vcihtIC8gNjApfWggJHttICUgNjB9bWA7Cn0KCmFzeW5jIGZ1bmN0aW9uIHBvc3RKc29uKHBhdGgsIHBheWxvYWQpIHsKICBjb25zdCByZXMgPSBhd2FpdCBmZXRjaChwYXRoLCB7CiAgICBtZXRob2Q6ICdQT1NUJywKICAgIGhlYWRlcnM6IHsgJ0NvbnRlbnQtVHlwZSc6ICdhcHBsaWNhdGlvbi9qc29uJyB9LAogICAgYm9keTogSlNPTi5zdHJpbmdpZnkocGF5bG9hZCB8fCB7fSkKICB9KTsKICBjb25zdCBkYXRhID0gYXdhaXQgcmVzLmpzb24oKS5jYXRjaCgoKSA9PiAoe30pKTsKICBpZiAoIXJlcy5vaykgdGhyb3cgbmV3IEVycm9yKGRhdGEuZXJyb3IgfHwgYFJlcXVlc3QgZmFpbGVkICgke3Jlcy5zdGF0dXN9KWApOwogIHJldHVybiBkYXRhOwp9CgpmdW5jdGlvbiBkcmF3Q2hhcnQoaGlzdG9yeSwgYmFzZWxpbmVNYnBzKSB7CiAgY29uc3QgY2FudmFzID0gJCgnc3BlZWRDaGFydCcpOwogIGlmICghY2FudmFzKSByZXR1cm47CiAgY29uc3QgcmVjdCA9IGNhbnZhcy5nZXRCb3VuZGluZ0NsaWVudFJlY3QoKTsKICBjb25zdCBkcHIgPSB3aW5kb3cuZGV2aWNlUGl4ZWxSYXRpbyB8fCAxOwogIGNvbnN0IHcgPSBNYXRoLm1heCgyMDAsIE1hdGguZmxvb3IocmVjdC53aWR0aCkpOwogIGNvbnN0IGggPSBNYXRoLm1heCgxMjAsIE1hdGguZmxvb3IocmVjdC5oZWlnaHQpKTsKICBpZiAoY2FudmFzLndpZHRoICE9PSB3ICogZHByIHx8IGNhbnZhcy5oZWlnaHQgIT09IGggKiBkcHIpIHsKICAgIGNhbnZhcy53aWR0aCA9IHcgKiBkcHI7CiAgICBjYW52YXMuaGVpZ2h0ID0gaCAqIGRwcjsKICB9CgogIGNvbnN0IGN0eCA9IGNhbnZhcy5nZXRDb250ZXh0KCcyZCcpOwogIGN0eC5zZXRUcmFuc2Zvcm0oZHByLCAwLCAwLCBkcHIsIDAsIDApOwogIGN0eC5jbGVhclJlY3QoMCwgMCwgdywgaCk7CgogIGNvbnN0IHBhZEwgPSA0NCwgcGFkUiA9IDEyLCBwYWRUID0gMTQsIHBhZEIgPSAyMjsKICBjb25zdCBwbG90VyA9IHcgLSBwYWRMIC0gcGFkUjsKICBjb25zdCBwbG90SCA9IGggLSBwYWRUIC0gcGFkQjsKCiAgbGV0IG1heFZhbCA9IE1hdGgubWF4KDEwLCBiYXNlbGluZU1icHMgKiAxLjMgfHwgMCk7CiAgZm9yIChjb25zdCBwdCBvZiBoaXN0b3J5KSB7CiAgICBpZiAocHQucmF3ID4gbWF4VmFsKSBtYXhWYWwgPSBwdC5yYXc7CiAgICBpZiAocHQuc21vb3RoID4gbWF4VmFsKSBtYXhWYWwgPSBwdC5zbW9vdGg7CiAgfQogIG1heFZhbCA9IE1hdGguY2VpbChtYXhWYWwgKiAxLjE1IC8gNSkgKiA1OwoKICBjdHguc3Ryb2tlU3R5bGUgPSAncmdiYSgxNDgsMTYzLDE4NCwwLjEyKSc7CiAgY3R4LmxpbmVXaWR0aCA9IDE7CiAgY3R4LmZpbGxTdHlsZSA9ICcjOGVhMGJhJzsKICBjdHguZm9udCA9ICcxMXB4IHVpLW1vbm9zcGFjZSwgTWVubG8sIENvbnNvbGFzLCBtb25vc3BhY2UnOwogIGN0eC50ZXh0QWxpZ24gPSAncmlnaHQnOwogIGN0eC50ZXh0QmFzZWxpbmUgPSAnbWlkZGxlJzsKCiAgY29uc3Qgc3RlcHMgPSA0OwogIGZvciAobGV0IGkgPSAwOyBpIDw9IHN0ZXBzOyBpKyspIHsKICAgIGNvbnN0IHkgPSBwYWRUICsgKHBsb3RIICogaSkgLyBzdGVwczsKICAgIGNvbnN0IHZhbCA9IG1heFZhbCAqICgxIC0gaSAvIHN0ZXBzKTsKICAgIGN0eC5iZWdpblBhdGgoKTsKICAgIGN0eC5tb3ZlVG8ocGFkTCwgeSk7CiAgICBjdHgubGluZVRvKHcgLSBwYWRSLCB5KTsKICAgIGN0eC5zdHJva2UoKTsKICAgIGN0eC5maWxsVGV4dCh2YWwudG9GaXhlZCgwKSwgcGFkTCAtIDcsIHkpOwogIH0KCiAgY3R4LnRleHRBbGlnbiA9ICdsZWZ0JzsKICBjdHguZmlsbFRleHQoJ01icHMnLCA0LCBwYWRUKTsKCiAgY29uc3QgdG9YID0gKGlkeCwgY291bnQpID0+IGNvdW50IDw9IDEgPyBwYWRMIDogcGFkTCArIChpZHggLyAoY291bnQgLSAxKSkgKiBwbG90VzsKICBjb25zdCB0b1kgPSAodmFsKSA9PiBwYWRUICsgcGxvdEggLSAoTWF0aC5taW4odmFsLCBtYXhWYWwpIC8gbWF4VmFsKSAqIHBsb3RIOwoKICBpZiAoYmFzZWxpbmVNYnBzID4gMCkgewogICAgY29uc3QgYnkgPSB0b1koYmFzZWxpbmVNYnBzKTsKICAgIGN0eC5zYXZlKCk7CiAgICBjdHguc3Ryb2tlU3R5bGUgPSAncmdiYSgyNTEsIDE5MSwgMzYsIDAuOCknOwogICAgY3R4LmxpbmVXaWR0aCA9IDEuNTsKICAgIGN0eC5zZXRMaW5lRGFzaChbNiwgNV0pOwogICAgY3R4LmJlZ2luUGF0aCgpOwogICAgY3R4Lm1vdmVUbyhwYWRMLCBieSk7CiAgICBjdHgubGluZVRvKHcgLSBwYWRSLCBieSk7CiAgICBjdHguc3Ryb2tlKCk7CiAgICBjdHgucmVzdG9yZSgpOwogIH0KCiAgaWYgKCFoaXN0b3J5Lmxlbmd0aCkgcmV0dXJuOwoKICBjdHguYmVnaW5QYXRoKCk7CiAgaGlzdG9yeS5mb3JFYWNoKChwdCwgaWR4KSA9PiB7CiAgICBjb25zdCB4ID0gdG9YKGlkeCwgaGlzdG9yeS5sZW5ndGgpOwogICAgY29uc3QgeSA9IHRvWShwdC5yYXcpOwogICAgaWYgKGlkeCA9PT0gMCkgY3R4Lm1vdmVUbyh4LCB5KTsKICAgIGVsc2UgY3R4LmxpbmVUbyh4LCB5KTsKICB9KTsKICBjdHguc3Ryb2tlU3R5bGUgPSAncmdiYSgxNDgsIDE2MywgMTg0LCAwLjU1KSc7CiAgY3R4LmxpbmVXaWR0aCA9IDEuNDsKICBjdHguc3Ryb2tlKCk7CgogIGNvbnN0IGdyYWQgPSBjdHguY3JlYXRlTGluZWFyR3JhZGllbnQoMCwgcGFkVCwgMCwgcGFkVCArIHBsb3RIKTsKICBncmFkLmFkZENvbG9yU3RvcCgwLCAncmdiYSgxNiwgMTg1LCAxMjksIDAuMzQpJyk7CiAgZ3JhZC5hZGRDb2xvclN0b3AoMSwgJ3JnYmEoMTYsIDE4NSwgMTI5LCAwLjAxKScpOwoKICBjdHguYmVnaW5QYXRoKCk7CiAgaGlzdG9yeS5mb3JFYWNoKChwdCwgaWR4KSA9PiB7CiAgICBjb25zdCB4ID0gdG9YKGlkeCwgaGlzdG9yeS5sZW5ndGgpOwogICAgY29uc3QgeSA9IHRvWShwdC5zbW9vdGgpOwogICAgaWYgKGlkeCA9PT0gMCkgY3R4Lm1vdmVUbyh4LCB5KTsKICAgIGVsc2UgY3R4LmxpbmVUbyh4LCB5KTsKICB9KTsKICBjb25zdCBsYXN0WCA9IHRvWChoaXN0b3J5Lmxlbmd0aCAtIDEsIGhpc3RvcnkubGVuZ3RoKTsKICBjdHgubGluZVRvKGxhc3RYLCBwYWRUICsgcGxvdEgpOwogIGN0eC5saW5lVG8ocGFkTCwgcGFkVCArIHBsb3RIKTsKICBjdHguY2xvc2VQYXRoKCk7CiAgY3R4LmZpbGxTdHlsZSA9IGdyYWQ7CiAgY3R4LmZpbGwoKTsKCiAgY3R4LmJlZ2luUGF0aCgpOwogIGhpc3RvcnkuZm9yRWFjaCgocHQsIGlkeCkgPT4gewogICAgY29uc3QgeCA9IHRvWChpZHgsIGhpc3RvcnkubGVuZ3RoKTsKICAgIGNvbnN0IHkgPSB0b1kocHQuc21vb3RoKTsKICAgIGlmIChpZHggPT09IDApIGN0eC5tb3ZlVG8oeCwgeSk7CiAgICBlbHNlIGN0eC5saW5lVG8oeCwgeSk7CiAgfSk7CiAgY3R4LnN0cm9rZVN0eWxlID0gJyMxMGI5ODEnOwogIGN0eC5saW5lV2lkdGggPSAyLjQ7CiAgY3R4LnN0cm9rZSgpOwp9CgpmdW5jdGlvbiBtYWtlQnV0dG9uKGxhYmVsLCBjbGFzc05hbWUsIG9uQ2xpY2spIHsKICBjb25zdCBidG4gPSBkb2N1bWVudC5jcmVhdGVFbGVtZW50KCdidXR0b24nKTsKICBidG4udHlwZSA9ICdidXR0b24nOwogIGJ0bi5jbGFzc05hbWUgPSBjbGFzc05hbWU7CiAgYnRuLnRleHRDb250ZW50ID0gbGFiZWw7CiAgYnRuLmFkZEV2ZW50TGlzdGVuZXIoJ2NsaWNrJywgb25DbGljayk7CiAgcmV0dXJuIGJ0bjsKfQoKZnVuY3Rpb24gcmVuZGVySm9icyhqb2JzKSB7CiAgY29uc3QgbGlzdCA9ICQoJ2pvYnNMaXN0Jyk7CiAgbGlzdC50ZXh0Q29udGVudCA9ICcnOwoKICBpZiAoIWpvYnMgfHwgam9icy5sZW5ndGggPT09IDApIHsKICAgIGNvbnN0IGVtcHR5ID0gZG9jdW1lbnQuY3JlYXRlRWxlbWVudCgnZGl2Jyk7CiAgICBlbXB0eS5jbGFzc05hbWUgPSAnZW1wdHktc3RhdGUnOwogICAgY29uc3QgcCA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoJ3AnKTsKICAgIHAudGV4dENvbnRlbnQgPSAnTm8gZG93bmxvYWRzIHlldC4nOwogICAgY29uc3QgcyA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoJ3NwYW4nKTsKICAgIHMuY2xhc3NOYW1lID0gJ211dGVkIHhzJzsKICAgIHMudGV4dENvbnRlbnQgPSAnUGFzdGUgYSBkaXJlY3QgZmlsZSBVUkwgYWJvdmUsIG9yIGNsaWNrIFJ1biAxw5cgdnMgTsOXIEJlbmNobWFyayB0byBzZWUgcGFyYWxsZWwgY2h1bmsgYWNjZWxlcmF0aW9uIG9mZmxpbmUuJzsKICAgIGVtcHR5LmFwcGVuZENoaWxkKHApOwogICAgZW1wdHkuYXBwZW5kQ2hpbGQocyk7CiAgICBsaXN0LmFwcGVuZENoaWxkKGVtcHR5KTsKICAgIHJldHVybjsKICB9CgogIGZvciAoY29uc3Qgam9iIG9mIGpvYnMpIHsKICAgIGNvbnN0IGl0ZW0gPSBkb2N1bWVudC5jcmVhdGVFbGVtZW50KCdkaXYnKTsKICAgIGl0ZW0uY2xhc3NOYW1lID0gJ2pvYi1pdGVtJzsKCiAgICBjb25zdCB0b3AgPSBkb2N1bWVudC5jcmVhdGVFbGVtZW50KCdkaXYnKTsKICAgIHRvcC5jbGFzc05hbWUgPSAnam9iLXRvcCc7CgogICAgY29uc3QgaW5mbyA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoJ2RpdicpOwogICAgY29uc3QgdGl0bGUgPSBkb2N1bWVudC5jcmVhdGVFbGVtZW50KCdkaXYnKTsKICAgIHRpdGxlLmNsYXNzTmFtZSA9ICdqb2ItdGl0bGUnOwogICAgdGl0bGUudGV4dENvbnRlbnQgPSBqb2IuZmlsZU5hbWUgKyAnICc7CgogICAgY29uc3QgdGFnID0gZG9jdW1lbnQuY3JlYXRlRWxlbWVudCgnc3BhbicpOwogICAgdGFnLmNsYXNzTmFtZSA9IGBzdGF0dXMtdGFnIHN0LSR7am9iLnN0YXR1c31gOwogICAgdGFnLnRleHRDb250ZW50ID0gam9iLnN0YXR1czsKICAgIHRpdGxlLmFwcGVuZENoaWxkKHRhZyk7CgogICAgY29uc3QgcGN0ID0gam9iLnRvdGFsQnl0ZXMgPiAwID8gTWF0aC5taW4oMTAwLCAoam9iLmRvd25sb2FkZWRCeXRlcyAvIGpvYi50b3RhbEJ5dGVzKSAqIDEwMCkgOiAwOwogICAgY29uc3QgbWV0YSA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoJ2RpdicpOwogICAgbWV0YS5jbGFzc05hbWUgPSAnam9iLW1ldGEgbW9ubyc7CiAgICBjb25zdCBwYXJ0cyA9IFsKICAgICAgYCR7Zm9ybWF0Qnl0ZXMoam9iLmRvd25sb2FkZWRCeXRlcyl9IC8gJHtqb2IudG90YWxCeXRlcyA+IDAgPyBmb3JtYXRCeXRlcyhqb2IudG90YWxCeXRlcykgOiAnVW5rbm93bid9ICgke3BjdC50b0ZpeGVkKDEpfSUpYCwKICAgICAgYCR7Zm9ybWF0U3BlZWQoam9iLnNtb290aGVkU3BlZWRCcHMpfWAsCiAgICAgIGAke2pvYi5jb25uZWN0aW9uc30gc3RyZWFtJHtqb2IuY29ubmVjdGlvbnMgPiAxID8gJ3MnIDogJyd9YCwKICAgICAgYEJ1ZjogJHtmb3JtYXRCeXRlcyhqb2IuYnVmZmVyZWRCeXRlcyl9YCwKICAgICAgam9iLnN0YXR1cyA9PT0gJ2Rvd25sb2FkaW5nJyA/IGBFVEE6ICR7Zm9ybWF0RXRhKGpvYi5ldGFTZWNvbmRzKX1gIDogYCR7am9iLmVsYXBzZWRTZWNvbmRzLnRvRml4ZWQoMSl9c2AKICAgIF07CiAgICBpZiAoam9iLnJldHJpZXMgPiAwKSBwYXJ0cy5wdXNoKGBSZXRyaWVzOiAke2pvYi5yZXRyaWVzfWApOwogICAgbWV0YS50ZXh0Q29udGVudCA9IHBhcnRzLmpvaW4oJyAgwrcgICcpOwoKICAgIGluZm8uYXBwZW5kQ2hpbGQodGl0bGUpOwogICAgaW5mby5hcHBlbmRDaGlsZChtZXRhKTsKCiAgICBpZiAoam9iLmVycm9yKSB7CiAgICAgIGNvbnN0IGVyciA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoJ2RpdicpOwogICAgICBlcnIuY2xhc3NOYW1lID0gJ2lubGluZS1lcnJvcic7CiAgICAgIGVyci50ZXh0Q29udGVudCA9IGpvYi5lcnJvcjsKICAgICAgaW5mby5hcHBlbmRDaGlsZChlcnIpOwogICAgfQoKICAgIGNvbnN0IGFjdGlvbnMgPSBkb2N1bWVudC5jcmVhdGVFbGVtZW50KCdkaXYnKTsKICAgIGFjdGlvbnMuY2xhc3NOYW1lID0gJ2pvYi1hY3Rpb25zJzsKICAgIGlmIChqb2Iuc3RhdHVzID09PSAnZG93bmxvYWRpbmcnIHx8IGpvYi5zdGF0dXMgPT09ICdwcm9iaW5nJykgewogICAgICBhY3Rpb25zLmFwcGVuZENoaWxkKG1ha2VCdXR0b24oJ1BhdXNlJywgJ21pbmktYnRuJywgKCkgPT4gam9iQWN0aW9uKGpvYi5pZCwgJ3BhdXNlJykpKTsKICAgICAgYWN0aW9ucy5hcHBlbmRDaGlsZChtYWtlQnV0dG9uKCdDYW5jZWwnLCAnbWluaS1idG4gZGFuZ2VyJywgKCkgPT4gam9iQWN0aW9uKGpvYi5pZCwgJ2NhbmNlbCcpKSk7CiAgICB9IGVsc2UgaWYgKGpvYi5zdGF0dXMgPT09ICdwYXVzZWQnKSB7CiAgICAgIGFjdGlvbnMuYXBwZW5kQ2hpbGQobWFrZUJ1dHRvbignUmVzdW1lJywgJ21pbmktYnRuJywgKCkgPT4gam9iQWN0aW9uKGpvYi5pZCwgJ3Jlc3VtZScpKSk7CiAgICAgIGFjdGlvbnMuYXBwZW5kQ2hpbGQobWFrZUJ1dHRvbignUmVtb3ZlJywgJ21pbmktYnRuIGRhbmdlcicsICgpID0+IGpvYkFjdGlvbihqb2IuaWQsICdyZW1vdmUnKSkpOwogICAgfSBlbHNlIGlmIChqb2Iuc3RhdHVzID09PSAnZXJyb3InKSB7CiAgICAgIGFjdGlvbnMuYXBwZW5kQ2hpbGQobWFrZUJ1dHRvbignUmV0cnknLCAnbWluaS1idG4nLCAoKSA9PiBqb2JBY3Rpb24oam9iLmlkLCAncmV0cnknKSkpOwogICAgICBhY3Rpb25zLmFwcGVuZENoaWxkKG1ha2VCdXR0b24oJ1JlbW92ZScsICdtaW5pLWJ0biBkYW5nZXInLCAoKSA9PiBqb2JBY3Rpb24oam9iLmlkLCAncmVtb3ZlJykpKTsKICAgIH0gZWxzZSB7CiAgICAgIGFjdGlvbnMuYXBwZW5kQ2hpbGQobWFrZUJ1dHRvbignUmVtb3ZlJywgJ21pbmktYnRuIGRhbmdlcicsICgpID0+IGpvYkFjdGlvbihqb2IuaWQsICdyZW1vdmUnKSkpOwogICAgfQoKICAgIHRvcC5hcHBlbmRDaGlsZChpbmZvKTsKICAgIHRvcC5hcHBlbmRDaGlsZChhY3Rpb25zKTsKICAgIGl0ZW0uYXBwZW5kQ2hpbGQodG9wKTsKCiAgICBjb25zdCB0cmFjayA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoJ2RpdicpOwogICAgdHJhY2suY2xhc3NOYW1lID0gJ3Byb2dyZXNzLXRyYWNrJzsKICAgIGNvbnN0IGZpbGwgPSBkb2N1bWVudC5jcmVhdGVFbGVtZW50KCdkaXYnKTsKICAgIGZpbGwuY2xhc3NOYW1lID0gJ3Byb2dyZXNzLWZpbGwnICsgKGpvYi5zdGF0dXMgPT09ICdwYXVzZWQnID8gJyBwYXVzZWQnIDogKGpvYi5zdGF0dXMgPT09ICdlcnJvcicgPyAnIGVycm9yJyA6ICcnKSk7CiAgICBmaWxsLnN0eWxlLndpZHRoID0gYCR7am9iLnN0YXR1cyA9PT0gJ2NvbXBsZXRlZCcgPyAxMDAgOiBwY3R9JWA7CiAgICB0cmFjay5hcHBlbmRDaGlsZChmaWxsKTsKICAgIGl0ZW0uYXBwZW5kQ2hpbGQodHJhY2spOwoKICAgIGlmIChqb2Iuc2VnbWVudHMgJiYgam9iLnNlZ21lbnRzLmxlbmd0aCA+IDApIHsKICAgICAgY29uc3Qgc3RyaXAgPSBkb2N1bWVudC5jcmVhdGVFbGVtZW50KCdkaXYnKTsKICAgICAgc3RyaXAuY2xhc3NOYW1lID0gJ3NlZy1zdHJpcCc7CiAgICAgIHN0cmlwLnN0eWxlLmdyaWRUZW1wbGF0ZUNvbHVtbnMgPSBgcmVwZWF0KCR7am9iLnNlZ21lbnRzLmxlbmd0aH0sIG1pbm1heCgwLCAxZnIpKWA7CgogICAgICBmb3IgKGNvbnN0IHNlZyBvZiBqb2Iuc2VnbWVudHMpIHsKICAgICAgICBjb25zdCBjZWxsID0gZG9jdW1lbnQuY3JlYXRlRWxlbWVudCgnZGl2Jyk7CiAgICAgICAgY2VsbC5jbGFzc05hbWUgPSAnc2VnLWNlbGwnOwogICAgICAgIGNvbnN0IHNlZ1BjdCA9IHNlZy5sZW4gPiAwID8gTWF0aC5taW4oMTAwLCAoc2VnLmRsIC8gc2VnLmxlbikgKiAxMDApIDogKHNlZy5zdCA9PT0gJ2RvbmUnID8gMTAwIDogMCk7CiAgICAgICAgY2VsbC50aXRsZSA9IGBTdHJlYW0gJHtzZWcuaSArIDF9OiAke3NlZ1BjdC50b0ZpeGVkKDApfSUgwrcgJHtmb3JtYXRTcGVlZChzZWcuYnBzKX0gwrcgJHtzZWcuc3R9YDsKICAgICAgICBjb25zdCBzZiA9IGRvY3VtZW50LmNyZWF0ZUVsZW1lbnQoJ2RpdicpOwogICAgICAgIHNmLmNsYXNzTmFtZSA9ICdzZWctZmlsbCcgKyAoc2VnLnN0ID09PSAnZG9uZScgPyAnIGRvbmUnIDogc2VnLnN0ID09PSAncmV0cnlpbmcnID8gJyByZXRyeWluZycgOiBzZWcuc3QgPT09ICdlcnJvcicgPyAnIGVycm9yJyA6ICcnKTsKICAgICAgICBzZi5zdHlsZS53aWR0aCA9IGAke3NlZ1BjdH0lYDsKICAgICAgICBjZWxsLmFwcGVuZENoaWxkKHNmKTsKICAgICAgICBzdHJpcC5hcHBlbmRDaGlsZChjZWxsKTsKICAgICAgfQogICAgICBpdGVtLmFwcGVuZENoaWxkKHN0cmlwKTsKICAgIH0KCiAgICBsaXN0LmFwcGVuZENoaWxkKGl0ZW0pOwogIH0KfQoKZnVuY3Rpb24gcmVuZGVyQmVuY2goYmVuY2gpIHsKICBjb25zdCBib3ggPSAkKCdiZW5jaEJveCcpOwogIGlmICghYmVuY2ggfHwgYmVuY2guc3RhdHVzID09PSAnaWRsZScpIHsKICAgIGJveC5oaWRkZW4gPSB0cnVlOwogICAgcmV0dXJuOwogIH0KICBib3guaGlkZGVuID0gZmFsc2U7CiAgJCgnYmVuY2hCYWRnZScpLnRleHRDb250ZW50ID0gYmVuY2guc3RhdHVzID09PSAnZG9uZScgPyBgJHtiZW5jaC5zcGVlZHVwLnRvRml4ZWQoMSl9w5cgZmFzdGVyYCA6IGJlbmNoLnN0YXR1cy50b1VwcGVyQ2FzZSgpOwogICQoJ2JlbmNoTGFiZWxOJykudGV4dENvbnRlbnQgPSBgJHtiZW5jaC5zdHJlYW1zfSBTdHJlYW1zIChWYWx5cmlhbkJvb3N0KWA7CiAgY29uc3QgbWF4QiA9IE1hdGgubWF4KGJlbmNoLnNpbmdsZU1icHMgfHwgMCwgYmVuY2gubXVsdGlNYnBzIHx8IDAsIDEpOwogICQoJ2JlbmNoQmFyMScpLnN0eWxlLndpZHRoID0gYCR7KChiZW5jaC5zaW5nbGVNYnBzIHx8IDApIC8gbWF4QikgKiAxMDB9JWA7CiAgJCgnYmVuY2hCYXJOJykuc3R5bGUud2lkdGggPSBgJHsoKGJlbmNoLm11bHRpTWJwcyB8fCAwKSAvIG1heEIpICogMTAwfSVgOwogICQoJ2JlbmNoVmFsMScpLnRleHRDb250ZW50ID0gYCR7KGJlbmNoLnNpbmdsZU1icHMgfHwgMCkudG9GaXhlZCgxKX0gTWJwc2A7CiAgJCgnYmVuY2hWYWxOJykudGV4dENvbnRlbnQgPSBgJHsoYmVuY2gubXVsdGlNYnBzIHx8IDApLnRvRml4ZWQoMSl9IE1icHNgOwogICQoJ2JlbmNoTm90ZScpLnRleHRDb250ZW50ID0gYmVuY2gubm90ZSB8fCAnJzsKfQoKZnVuY3Rpb24gcmVuZGVyU3RhdGUocykgewogIGxhdGVzdFN0YXRlID0gczsKCiAgJCgnY29ublBpbGwnKS5jbGFzc05hbWUgPSAnc3RhdHVzLXBpbGwgb25saW5lJzsKICAkKCdjb25uVGV4dCcpLnRleHRDb250ZW50ID0gJ0VuZ2luZSBDb25uZWN0ZWQnOwoKICAkKCdrcGlTbW9vdGgnKS50ZXh0Q29udGVudCA9IHMuY3VycmVudFNtb290aE1icHMudG9GaXhlZCgyKTsKICAkKCdrcGlSYXcnKS50ZXh0Q29udGVudCA9IHMuY3VycmVudFJhd01icHMudG9GaXhlZCgyKTsKICAkKCdrcGlTY29yZScpLnRleHRDb250ZW50ID0gTWF0aC5yb3VuZChzLnByb2JlLnN0YWJpbGl0eVNjb3JlKTsKCiAgY29uc3QgbGF0VGV4dCA9IHMucHJvYmUuc3RhdHVzID09PSAnb25saW5lJwogICAgPyBgUlRUICR7cy5wcm9iZS5sYXRlbmN5TXMudG9GaXhlZCgwKX1tcyDCtyBKaXR0ZXIgJHtzLnByb2JlLmppdHRlck1zLnRvRml4ZWQoMSl9bXNgCiAgICA6IChzLnByb2JlLnN0YXR1cyA9PT0gJ3BhdXNlZCcgPyAnUHJvYmUgcGF1c2VkJyA6ICdQcm9iZSB1bnJlYWNoYWJsZSAob2ZmbGluZT8pJyk7CiAgJCgna3BpUHJvYmVNZXRhJykudGV4dENvbnRlbnQgPSBsYXRUZXh0OwogICQoJ3Byb2JlRGV0YWlsJykudGV4dENvbnRlbnQgPSBgTG9zcyAke3MucHJvYmUubG9zc1BlcmNlbnQudG9GaXhlZCgxKX0lIMK3ICR7cy5wcm9iZS5zZW50IC0gcy5wcm9iZS5mYWlsZWR9LyR7cy5wcm9iZS5zZW50fSBva2A7CgogICQoJ2twaUJ1ZmZlcicpLnRleHRDb250ZW50ID0gcy50b3RhbEJ1ZmZlcmVkTWIudG9GaXhlZCgyKTsKICAkKCdrcGlTdHJlYW1zJykudGV4dENvbnRlbnQgPSBzLmFjdGl2ZVN0cmVhbXM7CiAgJCgnZG93bmxvYWRzRGlyVGV4dCcpLnRleHRDb250ZW50ID0gcy5kb3dubG9hZHNEaXI7CgogIGlmIChzLmJhc2VsaW5lTWJwcyA+IDApIHsKICAgICQoJ2twaUJhc2VsaW5lVGV4dCcpLnRleHRDb250ZW50ID0gYE9yaWdpbmFsOiAke3MuYmFzZWxpbmVNYnBzLnRvRml4ZWQoMSl9IE1icHNgOwogICAgaWYgKHMuY3VycmVudFNtb290aE1icHMgPiAwLjA1KSB7CiAgICAgIGNvbnN0IHJhdGlvID0gcy5jdXJyZW50U21vb3RoTWJwcyAvIHMuYmFzZWxpbmVNYnBzOwogICAgICAkKCdrcGlHYWluJykudGV4dENvbnRlbnQgPSBgJHtyYXRpby50b0ZpeGVkKDIpfcOXYDsKICAgIH0gZWxzZSB7CiAgICAgICQoJ2twaUdhaW4nKS50ZXh0Q29udGVudCA9ICdSZWFkeSc7CiAgICB9CiAgfSBlbHNlIHsKICAgICQoJ2twaUJhc2VsaW5lVGV4dCcpLnRleHRDb250ZW50ID0gJ09yaWdpbmFsOiBOb3Qgc2V0JzsKICAgICQoJ2twaUdhaW4nKS50ZXh0Q29udGVudCA9ICfigJQnOwogIH0KCiAgZG9jdW1lbnQucXVlcnlTZWxlY3RvckFsbCgnLm1vZGUtYnRuJykuZm9yRWFjaCgoYnRuKSA9PiB7CiAgICBidG4uY2xhc3NMaXN0LnRvZ2dsZSgnYWN0aXZlJywgYnRuLmRhdGFzZXQubW9kZSA9PT0gcy5tb2RlKTsKICB9KTsKCiAgaWYgKERhdGUubm93KCkgPiBzbGlkZXJTeW5jUGF1c2VkVW50aWwpIHsKICAgICQoJ2Nvbm5TbGlkZXInKS52YWx1ZSA9IHMuY29ubmVjdGlvbnM7CiAgICAkKCdjb25uU2xpZGVyVmFsJykudGV4dENvbnRlbnQgPSBgJHtzLmNvbm5lY3Rpb25zfSBzdHJlYW0ke3MuY29ubmVjdGlvbnMgPiAxID8gJ3MnIDogJyd9YDsKICAgICQoJ2J1ZlNsaWRlcicpLnZhbHVlID0gcy5idWZmZXJLYjsKICAgICQoJ2J1ZlNsaWRlclZhbCcpLnRleHRDb250ZW50ID0gYCR7KHMuYnVmZmVyS2IgLyAxMDI0KS50b0ZpeGVkKDIpfSBNQmA7CiAgICAkKCdwcm9iZVRvZ2dsZScpLmNoZWNrZWQgPSAhIXMucHJvYmUuZW5hYmxlZDsKICB9CgogIGRyYXdDaGFydChzLmhpc3RvcnkgfHwgW10sIHMuYmFzZWxpbmVNYnBzIHx8IDApOwogIHJlbmRlckJlbmNoKHMuYmVuY2gpOwogIHJlbmRlckpvYnMocy5qb2JzIHx8IFtdKTsKfQoKYXN5bmMgZnVuY3Rpb24gcG9sbCgpIHsKICB0cnkgewogICAgY29uc3QgcmVzID0gYXdhaXQgZmV0Y2goJy9hcGkvc3RhdGUnLCB7IGNhY2hlOiAnbm8tc3RvcmUnIH0pOwogICAgaWYgKCFyZXMub2spIHRocm93IG5ldyBFcnJvcignSFRUUCAnICsgcmVzLnN0YXR1cyk7CiAgICBjb25zdCBkYXRhID0gYXdhaXQgcmVzLmpzb24oKTsKICAgIHJlbmRlclN0YXRlKGRhdGEpOwogIH0gY2F0Y2ggewogICAgJCgnY29ublBpbGwnKS5jbGFzc05hbWUgPSAnc3RhdHVzLXBpbGwgb2ZmbGluZSc7CiAgICAkKCdjb25uVGV4dCcpLnRleHRDb250ZW50ID0gJ1NlcnZlciBEaXNjb25uZWN0ZWQnOwogIH0KfQoKYXN5bmMgZnVuY3Rpb24gam9iQWN0aW9uKGlkLCBhY3Rpb24pIHsKICB0cnkgewogICAgYXdhaXQgcG9zdEpzb24oJy9hcGkvam9iLWFjdGlvbicsIHsgaWQsIGFjdGlvbiB9KTsKICAgIHBvbGwoKTsKICB9IGNhdGNoIChlcnIpIHsKICAgIGNvbnNvbGUuZXJyb3IoZXJyKTsKICB9Cn0KCmRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoJy5tb2RlLWJ0bicpLmZvckVhY2goKGJ0bikgPT4gewogIGJ0bi5hZGRFdmVudExpc3RlbmVyKCdjbGljaycsIGFzeW5jICgpID0+IHsKICAgIGF3YWl0IHBvc3RKc29uKCcvYXBpL3NldHRpbmdzJywgeyBtb2RlOiBidG4uZGF0YXNldC5tb2RlIH0pOwogICAgcG9sbCgpOwogIH0pOwp9KTsKCiQoJ2Nvbm5TbGlkZXInKS5hZGRFdmVudExpc3RlbmVyKCdpbnB1dCcsIChlKSA9PiB7CiAgc2xpZGVyU3luY1BhdXNlZFVudGlsID0gRGF0ZS5ub3coKSArIDEyMDA7CiAgY29uc3QgdiA9IE51bWJlcihlLnRhcmdldC52YWx1ZSk7CiAgJCgnY29ublNsaWRlclZhbCcpLnRleHRDb250ZW50ID0gYCR7dn0gc3RyZWFtJHt2ID4gMSA/ICdzJyA6ICcnfWA7Cn0pOwokKCdjb25uU2xpZGVyJykuYWRkRXZlbnRMaXN0ZW5lcignY2hhbmdlJywgKGUpID0+IHsKICBwb3N0SnNvbignL2FwaS9zZXR0aW5ncycsIHsgY29ubmVjdGlvbnM6IE51bWJlcihlLnRhcmdldC52YWx1ZSkgfSkudGhlbihwb2xsKTsKfSk7CgokKCdidWZTbGlkZXInKS5hZGRFdmVudExpc3RlbmVyKCdpbnB1dCcsIChlKSA9PiB7CiAgc2xpZGVyU3luY1BhdXNlZFVudGlsID0gRGF0ZS5ub3coKSArIDEyMDA7CiAgY29uc3QgdiA9IE51bWJlcihlLnRhcmdldC52YWx1ZSk7CiAgJCgnYnVmU2xpZGVyVmFsJykudGV4dENvbnRlbnQgPSBgJHsodiAvIDEwMjQpLnRvRml4ZWQoMil9IE1CYDsKfSk7CiQoJ2J1ZlNsaWRlcicpLmFkZEV2ZW50TGlzdGVuZXIoJ2NoYW5nZScsIChlKSA9PiB7CiAgcG9zdEpzb24oJy9hcGkvc2V0dGluZ3MnLCB7IGJ1ZmZlcktiOiBOdW1iZXIoZS50YXJnZXQudmFsdWUpIH0pLnRoZW4ocG9sbCk7Cn0pOwoKJCgncHJvYmVUb2dnbGUnKS5hZGRFdmVudExpc3RlbmVyKCdjaGFuZ2UnLCAoZSkgPT4gewogIHBvc3RKc29uKCcvYXBpL3NldHRpbmdzJywgeyBwcm9iZUVuYWJsZWQ6IGUudGFyZ2V0LmNoZWNrZWQgfSkudGhlbihwb2xsKTsKfSk7CgokKCdzZXRCYXNlbGluZUJ0bicpLmFkZEV2ZW50TGlzdGVuZXIoJ2NsaWNrJywgYXN5bmMgKCkgPT4gewogIGNvbnN0IGN1cnJlbnQgPSBsYXRlc3RTdGF0ZSAmJiBsYXRlc3RTdGF0ZS5iYXNlbGluZU1icHMgPiAwID8gbGF0ZXN0U3RhdGUuYmFzZWxpbmVNYnBzLnRvRml4ZWQoMSkgOiAnJzsKICBjb25zdCBpbnB1dCA9IHByb21wdCgnRW50ZXIgeW91ciBvcmlnaW5hbCBzaW5nbGUtY29ubmVjdGlvbiAvIGJhc2VsaW5lIHNwZWVkIGluIE1icHMgKGUuZy4gNSBvciAxMi41KTonLCBjdXJyZW50KTsKICBpZiAoaW5wdXQgPT09IG51bGwpIHJldHVybjsKICBjb25zdCB2YWwgPSBwYXJzZUZsb2F0KGlucHV0KTsKICBpZiAoIWlzTmFOKHZhbCkgJiYgdmFsID49IDApIHsKICAgIGF3YWl0IHBvc3RKc29uKCcvYXBpL3NldHRpbmdzJywgeyBiYXNlbGluZU1icHM6IHZhbCB9KTsKICAgIHBvbGwoKTsKICB9Cn0pOwoKJCgnZG93bmxvYWRGb3JtJykuYWRkRXZlbnRMaXN0ZW5lcignc3VibWl0JywgYXN5bmMgKGUpID0+IHsKICBlLnByZXZlbnREZWZhdWx0KCk7CiAgY29uc3QgZXJyRWwgPSAkKCdmb3JtRXJyb3InKTsKICBlcnJFbC5oaWRkZW4gPSB0cnVlOwogIGNvbnN0IHVybCA9ICQoJ3VybElucHV0JykudmFsdWUudHJpbSgpOwogIGNvbnN0IGZpbGVOYW1lID0gJCgnbmFtZUlucHV0JykudmFsdWUudHJpbSgpOwogIHRyeSB7CiAgICBhd2FpdCBwb3N0SnNvbignL2FwaS9kb3dubG9hZCcsIHsKICAgICAgdXJsLAogICAgICBmaWxlTmFtZSwKICAgICAgY29ubmVjdGlvbnM6IE51bWJlcigkKCdjb25uU2xpZGVyJykudmFsdWUpLAogICAgICBidWZmZXJLYjogTnVtYmVyKCQoJ2J1ZlNsaWRlcicpLnZhbHVlKQogICAgfSk7CiAgICAkKCd1cmxJbnB1dCcpLnZhbHVlID0gJyc7CiAgICAkKCduYW1lSW5wdXQnKS52YWx1ZSA9ICcnOwogICAgcG9sbCgpOwogIH0gY2F0Y2ggKGVycikgewogICAgZXJyRWwudGV4dENvbnRlbnQgPSBlcnIubWVzc2FnZTsKICAgIGVyckVsLmhpZGRlbiA9IGZhbHNlOwogIH0KfSk7CgokKCdzZWxmVGVzdEJ0bicpLmFkZEV2ZW50TGlzdGVuZXIoJ2NsaWNrJywgYXN5bmMgKCkgPT4gewogIGNvbnN0IHN0cmVhbXMgPSBNYXRoLm1heCgyLCBOdW1iZXIoJCgnY29ublNsaWRlcicpLnZhbHVlKSB8fCA4KTsKICBhd2FpdCBwb3N0SnNvbignL2FwaS9zZWxmdGVzdCcsIHsgc3RyZWFtcyB9KTsKICBwb2xsKCk7Cn0pOwoKJCgnb3BlbkZvbGRlckJ0bicpLmFkZEV2ZW50TGlzdGVuZXIoJ2NsaWNrJywgKCkgPT4gewogIHBvc3RKc29uKCcvYXBpL29wZW4tZm9sZGVyJywge30pLmNhdGNoKCgpID0+IHt9KTsKfSk7Cgp3aW5kb3cuYWRkRXZlbnRMaXN0ZW5lcigncmVzaXplJywgKCkgPT4gewogIGlmIChsYXRlc3RTdGF0ZSkgZHJhd0NoYXJ0KGxhdGVzdFN0YXRlLmhpc3RvcnkgfHwgW10sIGxhdGVzdFN0YXRlLmJhc2VsaW5lTWJwcyB8fCAwKTsKfSk7Cgpwb2xsKCk7CnNldEludGVydmFsKHBvbGwsIDQwMCk7Cg==");
        private static readonly byte[] StylesCss = Convert.FromBase64String("OnJvb3QgewogIC0tYmc6ICMwNzBiMTA7CiAgLS1zdXJmYWNlOiAjMGUxNTFmOwogIC0tc3VyZmFjZS0yOiAjMTQxZTJjOwogIC0tYm9yZGVyOiAjMWUyZDQwOwogIC0tZW1lcmFsZDogIzEwYjk4MTsKICAtLWVtZXJhbGQtZ2xvdzogcmdiYSgxNiwgMTg1LCAxMjksIDAuMzIpOwogIC0tY3lhbjogIzIyZDNlZTsKICAtLXZpb2xldDogI2E3OGJmYTsKICAtLWFtYmVyOiAjZmJiZjI0OwogIC0tZGFuZ2VyOiAjZjg3MTcxOwogIC0tdGV4dDogI2YxZjVmOTsKICAtLW11dGVkOiAjOTRhM2I4Owp9CiogeyBib3gtc2l6aW5nOiBib3JkZXItYm94OyBtYXJnaW46IDA7IHBhZGRpbmc6IDA7IH0KYm9keSB7CiAgZm9udC1mYW1pbHk6ICJTZWdvZSBVSSIsIHN5c3RlbS11aSwgLWFwcGxlLXN5c3RlbSwgc2Fucy1zZXJpZjsKICBiYWNrZ3JvdW5kOiByYWRpYWwtZ3JhZGllbnQoY2lyY2xlIGF0IDUwJSAwJSwgcmdiYSgxNiwgMTg1LCAxMjksIDAuMTEpLCB0cmFuc3BhcmVudCA1MCUpLCB2YXIoLS1iZyk7CiAgY29sb3I6IHZhcigtLXRleHQpOwogIGxpbmUtaGVpZ2h0OiAxLjU7CiAgbWluLWhlaWdodDogMTAwdmg7Cn0KLm1vbm8geyBmb250LWZhbWlseTogdWktbW9ub3NwYWNlLCBDb25zb2xhcywgTWVubG8sIG1vbm9zcGFjZTsgfQoubXV0ZWQgeyBjb2xvcjogdmFyKC0tbXV0ZWQpOyB9Ci5zbWFsbCB7IGZvbnQtc2l6ZTogMC44NXJlbTsgfQoueHMgeyBmb250LXNpemU6IDAuNzhyZW07IH0KLmFwcC1zaGVsbCB7IG1heC13aWR0aDogMTE4MHB4OyBtYXJnaW46IDAgYXV0bzsgcGFkZGluZzogMjJweCAyMHB4IDYwcHg7IGRpc3BsYXk6IGZsZXg7IGZsZXgtZGlyZWN0aW9uOiBjb2x1bW47IGdhcDogMThweDsgfQoudG9wYmFyIHsgZGlzcGxheTogZmxleDsgYWxpZ24taXRlbXM6IGNlbnRlcjsganVzdGlmeS1jb250ZW50OiBzcGFjZS1iZXR3ZWVuOyBnYXA6IDE0cHg7IGZsZXgtd3JhcDogd3JhcDsgcGFkZGluZy1ib3R0b206IDE0cHg7IGJvcmRlci1ib3R0b206IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyB9Ci5icmFuZCB7IGRpc3BsYXk6IGZsZXg7IGFsaWduLWl0ZW1zOiBjZW50ZXI7IGdhcDogMTJweDsgfQoubG9nby1tYXJrIHsgd2lkdGg6IDQycHg7IGhlaWdodDogNDJweDsgYm9yZGVyLXJhZGl1czogMTJweDsgYmFja2dyb3VuZDogIzBhMTIxYTsgYm9yZGVyOiAxcHggc29saWQgcmdiYSgxNiwxODUsMTI5LDAuNDUpOyBkaXNwbGF5OiBncmlkOyBwbGFjZS1pdGVtczogY2VudGVyOyBib3gtc2hhZG93OiAwIDAgMjBweCB2YXIoLS1lbWVyYWxkLWdsb3cpOyB9Ci5icmFuZCBoMSB7IGZvbnQtc2l6ZTogMS4yNXJlbTsgZm9udC13ZWlnaHQ6IDgwMDsgbGV0dGVyLXNwYWNpbmc6IC0wLjAyZW07IH0KLnN1YnRpdGxlIHsgZm9udC1zaXplOiAwLjgycmVtOyBjb2xvcjogdmFyKC0tbXV0ZWQpOyB9Ci50b3BiYXItYWN0aW9ucyB7IGRpc3BsYXk6IGZsZXg7IGFsaWduLWl0ZW1zOiBjZW50ZXI7IGdhcDogMTBweDsgZmxleC13cmFwOiB3cmFwOyB9Ci5zdGF0dXMtcGlsbCB7IGRpc3BsYXk6IGlubGluZS1mbGV4OyBhbGlnbi1pdGVtczogY2VudGVyOyBnYXA6IDhweDsgcGFkZGluZzogN3B4IDEycHg7IGJvcmRlci1yYWRpdXM6IDk5OXB4OyBmb250LXNpemU6IDAuODJyZW07IGZvbnQtd2VpZ2h0OiA3MDA7IGJvcmRlcjogMXB4IHNvbGlkIHZhcigtLWJvcmRlcik7IGJhY2tncm91bmQ6IHZhcigtLXN1cmZhY2UpOyB9Ci5zdGF0dXMtcGlsbCAuZG90IHsgd2lkdGg6IDhweDsgaGVpZ2h0OiA4cHg7IGJvcmRlci1yYWRpdXM6IDUwJTsgYmFja2dyb3VuZDogdmFyKC0tZW1lcmFsZCk7IGJveC1zaGFkb3c6IDAgMCA4cHggdmFyKC0tZW1lcmFsZCk7IH0KLnN0YXR1cy1waWxsLm9mZmxpbmUgLmRvdCB7IGJhY2tncm91bmQ6IHZhcigtLWRhbmdlcik7IGJveC1zaGFkb3c6IDAgMCA4cHggdmFyKC0tZGFuZ2VyKTsgfQouYnRuIHsgZGlzcGxheTogaW5saW5lLWZsZXg7IGFsaWduLWl0ZW1zOiBjZW50ZXI7IGp1c3RpZnktY29udGVudDogY2VudGVyOyBnYXA6IDZweDsgcGFkZGluZzogOXB4IDE1cHg7IGJvcmRlci1yYWRpdXM6IDEwcHg7IGJvcmRlcjogMXB4IHNvbGlkIHZhcigtLWJvcmRlcik7IGZvbnQtd2VpZ2h0OiA3MDA7IGZvbnQtc2l6ZTogMC44NnJlbTsgY3Vyc29yOiBwb2ludGVyOyB0ZXh0LWRlY29yYXRpb246IG5vbmU7IGJhY2tncm91bmQ6IHZhcigtLXN1cmZhY2UtMik7IGNvbG9yOiB2YXIoLS10ZXh0KTsgfQouYnRuLXByaW1hcnkgeyBiYWNrZ3JvdW5kOiB2YXIoLS1lbWVyYWxkKTsgYm9yZGVyLWNvbG9yOiB2YXIoLS1lbWVyYWxkKTsgY29sb3I6ICMwNDE1MGU7IH0KLmJ0bi1zZWNvbmRhcnkgeyBiYWNrZ3JvdW5kOiB2YXIoLS1zdXJmYWNlLTIpOyBjb2xvcjogdmFyKC0tdGV4dCk7IH0KLmJ0bi1naG9zdCB7IGJhY2tncm91bmQ6IHZhcigtLXN1cmZhY2UpOyBjb2xvcjogdmFyKC0tdGV4dCk7IH0KLmJ0bi1jb2ZmZWUgeyBiYWNrZ3JvdW5kOiAjMWIxNzEwOyBjb2xvcjogdmFyKC0tYW1iZXIpOyBib3JkZXItY29sb3I6IHJnYmEoMjUxLDE5MSwzNiwwLjM1KTsgfQouY2FyZCB7IGJhY2tncm91bmQ6IHZhcigtLXN1cmZhY2UpOyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyBib3JkZXItcmFkaXVzOiAxNnB4OyBwYWRkaW5nOiAxOHB4OyB9Ci5oZXJvLWdyaWQgeyBkaXNwbGF5OiBncmlkOyBncmlkLXRlbXBsYXRlLWNvbHVtbnM6IHJlcGVhdChhdXRvLWZpdCwgbWlubWF4KDIyMHB4LCAxZnIpKTsgZ2FwOiAxNHB4OyB9Ci5rcGktY2FyZCB7IGRpc3BsYXk6IGZsZXg7IGZsZXgtZGlyZWN0aW9uOiBjb2x1bW47IGdhcDogNHB4OyBib3JkZXItdG9wOiAycHggc29saWQgdmFyKC0tZW1lcmFsZCk7IH0KLmtwaS1jYXJkLmFjY2VudC1jeWFuIHsgYm9yZGVyLXRvcC1jb2xvcjogdmFyKC0tY3lhbik7IH0KLmtwaS1jYXJkLmFjY2VudC12aW9sZXQgeyBib3JkZXItdG9wLWNvbG9yOiB2YXIoLS12aW9sZXQpOyB9Ci5rcGktY2FyZC5hY2NlbnQtYW1iZXIgeyBib3JkZXItdG9wLWNvbG9yOiB2YXIoLS1hbWJlcik7IH0KLmtwaS1sYWJlbCB7IGZvbnQtc2l6ZTogMC43OHJlbTsgdGV4dC10cmFuc2Zvcm06IHVwcGVyY2FzZTsgbGV0dGVyLXNwYWNpbmc6IDAuMDVlbTsgY29sb3I6IHZhcigtLW11dGVkKTsgZm9udC13ZWlnaHQ6IDcwMDsgfQoua3BpLXZhbHVlIHsgZm9udC1zaXplOiAxLjY1cmVtOyBmb250LXdlaWdodDogODAwOyB9Ci5rcGktdmFsdWUgc21hbGwgeyBmb250LXNpemU6IDAuODVyZW07IGNvbG9yOiB2YXIoLS1tdXRlZCk7IGZvbnQtd2VpZ2h0OiA2MDA7IH0KLmtwaS1zdWIgeyBmb250LXNpemU6IDAuOHJlbTsgY29sb3I6IHZhcigtLW11dGVkKTsgfQoubGluay1idG4geyBiYWNrZ3JvdW5kOiBub25lOyBib3JkZXI6IG5vbmU7IGNvbG9yOiB2YXIoLS1lbWVyYWxkKTsgZm9udC13ZWlnaHQ6IDcwMDsgY3Vyc29yOiBwb2ludGVyOyBtYXJnaW4tbGVmdDogNnB4OyB0ZXh0LWRlY29yYXRpb246IHVuZGVybGluZTsgfQoubWFpbi1ncmlkIHsgZGlzcGxheTogZ3JpZDsgZ3JpZC10ZW1wbGF0ZS1jb2x1bW5zOiAxLjQ1ZnIgMWZyOyBnYXA6IDE2cHg7IH0KQG1lZGlhIChtYXgtd2lkdGg6IDkwMHB4KSB7IC5tYWluLWdyaWQgeyBncmlkLXRlbXBsYXRlLWNvbHVtbnM6IDFmcjsgfSB9Ci5jYXJkLWhlYWQgeyBkaXNwbGF5OiBmbGV4OyBqdXN0aWZ5LWNvbnRlbnQ6IHNwYWNlLWJldHdlZW47IGFsaWduLWl0ZW1zOiBmbGV4LXN0YXJ0OyBnYXA6IDEycHg7IG1hcmdpbi1ib3R0b206IDE0cHg7IGZsZXgtd3JhcDogd3JhcDsgfQouY2FyZC1oZWFkIGgyIHsgZm9udC1zaXplOiAxLjAycmVtOyBmb250LXdlaWdodDogODAwOyB9Ci5sZWdlbmQgeyBkaXNwbGF5OiBmbGV4OyBnYXA6IDEycHg7IGZvbnQtc2l6ZTogMC43OHJlbTsgY29sb3I6IHZhcigtLW11dGVkKTsgfQoubGVnLWl0ZW0geyBkaXNwbGF5OiBpbmxpbmUtZmxleDsgYWxpZ24taXRlbXM6IGNlbnRlcjsgZ2FwOiA2cHg7IH0KLnN3IHsgd2lkdGg6IDEwcHg7IGhlaWdodDogMTBweDsgYm9yZGVyLXJhZGl1czogM3B4OyBkaXNwbGF5OiBpbmxpbmUtYmxvY2s7IH0KLnN3LXJhdyB7IGJhY2tncm91bmQ6IHJnYmEoMTQ4LDE2MywxODQsMC42KTsgfQouc3ctc21vb3RoIHsgYmFja2dyb3VuZDogdmFyKC0tZW1lcmFsZCk7IH0KLnN3LWJhc2UgeyBiYWNrZ3JvdW5kOiB2YXIoLS1hbWJlcik7IH0KLmNhbnZhcy13cmFwIHsgaGVpZ2h0OiAyMjBweDsgd2lkdGg6IDEwMCU7IH0KI3NwZWVkQ2hhcnQgeyB3aWR0aDogMTAwJTsgaGVpZ2h0OiAxMDAlOyBkaXNwbGF5OiBibG9jazsgfQoubW9kZS1ncmlkIHsgZGlzcGxheTogZ3JpZDsgZ3JpZC10ZW1wbGF0ZS1jb2x1bW5zOiByZXBlYXQoMywgMWZyKTsgZ2FwOiA4cHg7IG1hcmdpbi1ib3R0b206IDE2cHg7IH0KLm1vZGUtYnRuIHsgYmFja2dyb3VuZDogdmFyKC0tc3VyZmFjZS0yKTsgYm9yZGVyOiAxcHggc29saWQgdmFyKC0tYm9yZGVyKTsgYm9yZGVyLXJhZGl1czogMTFweDsgcGFkZGluZzogMTBweCA4cHg7IGNvbG9yOiB2YXIoLS10ZXh0KTsgdGV4dC1hbGlnbjogbGVmdDsgY3Vyc29yOiBwb2ludGVyOyBkaXNwbGF5OiBmbGV4OyBmbGV4LWRpcmVjdGlvbjogY29sdW1uOyBnYXA6IDJweDsgfQoubW9kZS1idG4gc3BhbiB7IGZvbnQtc2l6ZTogMC43NXJlbTsgY29sb3I6IHZhcigtLWVtZXJhbGQpOyBmb250LXdlaWdodDogNjAwOyB9Ci5tb2RlLWJ0biBzbWFsbCB7IGZvbnQtc2l6ZTogMC43cmVtOyBjb2xvcjogdmFyKC0tbXV0ZWQpOyB9Ci5tb2RlLWJ0bi5hY3RpdmUgeyBib3JkZXItY29sb3I6IHZhcigtLWVtZXJhbGQpOyBiYWNrZ3JvdW5kOiByZ2JhKDE2LDE4NSwxMjksMC4xMik7IH0KLnNsaWRlci1ncm91cCB7IG1hcmdpbi1ib3R0b206IDE0cHg7IH0KLnNsaWRlci1yb3cgeyBkaXNwbGF5OiBmbGV4OyBqdXN0aWZ5LWNvbnRlbnQ6IHNwYWNlLWJldHdlZW47IGFsaWduLWl0ZW1zOiBjZW50ZXI7IGZvbnQtc2l6ZTogMC44NHJlbTsgbWFyZ2luLWJvdHRvbTogNnB4OyB9Ci5iYWRnZSB7IHBhZGRpbmc6IDJweCA4cHg7IGJvcmRlci1yYWRpdXM6IDZweDsgYmFja2dyb3VuZDogcmdiYSgxNiwxODUsMTI5LDAuMTQpOyBjb2xvcjogdmFyKC0tZW1lcmFsZCk7IGZvbnQtc2l6ZTogMC43OHJlbTsgZm9udC13ZWlnaHQ6IDcwMDsgfQppbnB1dFt0eXBlPSJyYW5nZSJdIHsgd2lkdGg6IDEwMCU7IGFjY2VudC1jb2xvcjogdmFyKC0tZW1lcmFsZCk7IH0KLnByb2JlLXJvdyB7IGRpc3BsYXk6IGZsZXg7IGp1c3RpZnktY29udGVudDogc3BhY2UtYmV0d2VlbjsgYWxpZ24taXRlbXM6IGNlbnRlcjsgcGFkZGluZy10b3A6IDEwcHg7IGJvcmRlci10b3A6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyB9Ci5kbC1mb3JtIHsgZGlzcGxheTogZ3JpZDsgZ3JpZC10ZW1wbGF0ZS1jb2x1bW5zOiAxZnIgMjIwcHggYXV0bzsgZ2FwOiAxMHB4OyBtYXJnaW4tYm90dG9tOiAxMnB4OyB9CkBtZWRpYSAobWF4LXdpZHRoOiA3ODBweCkgeyAuZGwtZm9ybSB7IGdyaWQtdGVtcGxhdGUtY29sdW1uczogMWZyOyB9IH0KLmRsLWZvcm0gaW5wdXQgeyBiYWNrZ3JvdW5kOiB2YXIoLS1iZyk7IGJvcmRlcjogMXB4IHNvbGlkIHZhcigtLWJvcmRlcik7IGJvcmRlci1yYWRpdXM6IDEwcHg7IHBhZGRpbmc6IDEwcHggMTJweDsgY29sb3I6IHZhcigtLXRleHQpOyBmb250LXNpemU6IDAuOXJlbTsgfQouaW5saW5lLWVycm9yIHsgY29sb3I6IHZhcigtLWRhbmdlcik7IGZvbnQtc2l6ZTogMC44NHJlbTsgbWFyZ2luLWJvdHRvbTogMTBweDsgfQouYmVuY2gtYm94IHsgYmFja2dyb3VuZDogdmFyKC0tc3VyZmFjZS0yKTsgYm9yZGVyOiAxcHggc29saWQgdmFyKC0tYm9yZGVyKTsgYm9yZGVyLXJhZGl1czogMTJweDsgcGFkZGluZzogMTRweDsgbWFyZ2luLWJvdHRvbTogMTRweDsgfQouYmVuY2gtaGVhZCB7IGRpc3BsYXk6IGZsZXg7IGp1c3RpZnktY29udGVudDogc3BhY2UtYmV0d2VlbjsgYWxpZ24taXRlbXM6IGNlbnRlcjsgbWFyZ2luLWJvdHRvbTogMTBweDsgfQouYmVuY2gtcm93IHsgZGlzcGxheTogZ3JpZDsgZ3JpZC10ZW1wbGF0ZS1jb2x1bW5zOiAxODVweCAxZnIgODJweDsgZ2FwOiAxMHB4OyBhbGlnbi1pdGVtczogY2VudGVyOyBtYXJnaW4tYm90dG9tOiA4cHg7IGZvbnQtc2l6ZTogMC44MnJlbTsgfQouYmVuY2gtdHJhY2sgeyBoZWlnaHQ6IDEwcHg7IGJhY2tncm91bmQ6IHZhcigtLWJnKTsgYm9yZGVyLXJhZGl1czogOTk5cHg7IG92ZXJmbG93OiBoaWRkZW47IH0KLmJlbmNoLWZpbGwgeyBoZWlnaHQ6IDEwMCU7IGJvcmRlci1yYWRpdXM6IDk5OXB4OyB0cmFuc2l0aW9uOiB3aWR0aCAwLjI1cyBlYXNlOyB9Ci5iZW5jaC1maWxsLnNpbmdsZSB7IGJhY2tncm91bmQ6IHZhcigtLW11dGVkKTsgfQouYmVuY2gtZmlsbC5tdWx0aSB7IGJhY2tncm91bmQ6IHZhcigtLWVtZXJhbGQpOyB9Ci5qb2JzLWxpc3QgeyBkaXNwbGF5OiBmbGV4OyBmbGV4LWRpcmVjdGlvbjogY29sdW1uOyBnYXA6IDEwcHg7IH0KLmVtcHR5LXN0YXRlIHsgdGV4dC1hbGlnbjogY2VudGVyOyBwYWRkaW5nOiAyNHB4IDEycHg7IGJvcmRlcjogMXB4IGRhc2hlZCB2YXIoLS1ib3JkZXIpOyBib3JkZXItcmFkaXVzOiAxMnB4OyB9Ci5qb2ItaXRlbSB7IGJhY2tncm91bmQ6IHZhcigtLXN1cmZhY2UtMik7IGJvcmRlcjogMXB4IHNvbGlkIHZhcigtLWJvcmRlcik7IGJvcmRlci1yYWRpdXM6IDEycHg7IHBhZGRpbmc6IDE0cHg7IGRpc3BsYXk6IGZsZXg7IGZsZXgtZGlyZWN0aW9uOiBjb2x1bW47IGdhcDogOHB4OyB9Ci5qb2ItdG9wIHsgZGlzcGxheTogZmxleDsganVzdGlmeS1jb250ZW50OiBzcGFjZS1iZXR3ZWVuOyBnYXA6IDEycHg7IGZsZXgtd3JhcDogd3JhcDsgYWxpZ24taXRlbXM6IGNlbnRlcjsgfQouam9iLXRpdGxlIHsgZm9udC13ZWlnaHQ6IDcwMDsgZm9udC1zaXplOiAwLjk0cmVtOyB9Ci5qb2ItbWV0YSB7IGZvbnQtc2l6ZTogMC43OHJlbTsgY29sb3I6IHZhcigtLW11dGVkKTsgfQouc3RhdHVzLXRhZyB7IGZvbnQtc2l6ZTogMC43MnJlbTsgdGV4dC10cmFuc2Zvcm06IHVwcGVyY2FzZTsgcGFkZGluZzogMnB4IDdweDsgYm9yZGVyLXJhZGl1czogNnB4OyBiYWNrZ3JvdW5kOiByZ2JhKDE2LDE4NSwxMjksMC4xNik7IGNvbG9yOiB2YXIoLS1lbWVyYWxkKTsgbWFyZ2luLWxlZnQ6IDZweDsgfQouc3RhdHVzLXRhZy5zdC1lcnJvciB7IGJhY2tncm91bmQ6IHJnYmEoMjQ4LDExMywxMTMsMC4xOCk7IGNvbG9yOiB2YXIoLS1kYW5nZXIpOyB9Ci5zdGF0dXMtdGFnLnN0LXBhdXNlZCB7IGJhY2tncm91bmQ6IHJnYmEoMjUxLDE5MSwzNiwwLjE4KTsgY29sb3I6IHZhcigtLWFtYmVyKTsgfQouam9iLWFjdGlvbnMgeyBkaXNwbGF5OiBmbGV4OyBnYXA6IDZweDsgfQoubWluaS1idG4geyBwYWRkaW5nOiA1cHggMTBweDsgYm9yZGVyLXJhZGl1czogN3B4OyBib3JkZXI6IDFweCBzb2xpZCB2YXIoLS1ib3JkZXIpOyBiYWNrZ3JvdW5kOiB2YXIoLS1zdXJmYWNlKTsgY29sb3I6IHZhcigtLXRleHQpOyBmb250LXNpemU6IDAuNzhyZW07IGZvbnQtd2VpZ2h0OiA3MDA7IGN1cnNvcjogcG9pbnRlcjsgfQoubWluaS1idG4uZGFuZ2VyIHsgY29sb3I6IHZhcigtLWRhbmdlcik7IH0KLnByb2dyZXNzLXRyYWNrIHsgaGVpZ2h0OiA4cHg7IGJhY2tncm91bmQ6IHZhcigtLWJnKTsgYm9yZGVyLXJhZGl1czogOTk5cHg7IG92ZXJmbG93OiBoaWRkZW47IH0KLnByb2dyZXNzLWZpbGwgeyBoZWlnaHQ6IDEwMCU7IGJhY2tncm91bmQ6IHZhcigtLWVtZXJhbGQpOyB0cmFuc2l0aW9uOiB3aWR0aCAwLjI1cyBlYXNlOyB9Ci5wcm9ncmVzcy1maWxsLnBhdXNlZCB7IGJhY2tncm91bmQ6IHZhcigtLWFtYmVyKTsgfQoucHJvZ3Jlc3MtZmlsbC5lcnJvciB7IGJhY2tncm91bmQ6IHZhcigtLWRhbmdlcik7IH0KLnNlZy1zdHJpcCB7IGRpc3BsYXk6IGdyaWQ7IGdhcDogNHB4OyB9Ci5zZWctY2VsbCB7IGhlaWdodDogNnB4OyBiYWNrZ3JvdW5kOiB2YXIoLS1iZyk7IGJvcmRlci1yYWRpdXM6IDRweDsgb3ZlcmZsb3c6IGhpZGRlbjsgfQouc2VnLWZpbGwgeyBoZWlnaHQ6IDEwMCU7IGJhY2tncm91bmQ6IHZhcigtLWN5YW4pOyB9Ci5zZWctZmlsbC5kb25lIHsgYmFja2dyb3VuZDogdmFyKC0tZW1lcmFsZCk7IH0KLnNlZy1maWxsLnJldHJ5aW5nIHsgYmFja2dyb3VuZDogdmFyKC0tYW1iZXIpOyB9Ci5zZWctZmlsbC5lcnJvciB7IGJhY2tncm91bmQ6IHZhcigtLWRhbmdlcik7IH0KLmluZm8tY2FyZCBzdW1tYXJ5IHsgZm9udC13ZWlnaHQ6IDcwMDsgY3Vyc29yOiBwb2ludGVyOyB9Ci5pbmZvLWJvZHkgeyBtYXJnaW4tdG9wOiAxMnB4OyBkaXNwbGF5OiBmbGV4OyBmbGV4LWRpcmVjdGlvbjogY29sdW1uOyBnYXA6IDhweDsgZm9udC1zaXplOiAwLjg4cmVtOyBjb2xvcjogdmFyKC0tbXV0ZWQpOyB9Ci5pbmZvLWJvZHkgc3Ryb25nIHsgY29sb3I6IHZhcigtLXRleHQpOyB9Cg==");

        public static byte[] Get(string name)
        {
            if (name == "index.html") return IndexHtml;
            if (name == "app.js") return AppJs;
            if (name == "styles.css") return StylesCss;
            return null;
        }
    }

    public static class Program
    {
        private const int DefaultPort = 8787;

        private static Icon CreateValyrianIcon()
        {
            Bitmap bmp = new Bitmap(32, 32);
            using (Graphics g = Graphics.FromImage(bmp))
            {
                g.SmoothingMode = SmoothingMode.AntiAlias;
                g.Clear(Color.FromArgb(7, 11, 16));
                using (SolidBrush glow = new SolidBrush(Color.FromArgb(55, 16, 185, 129)))
                {
                    g.FillEllipse(glow, 2, 2, 28, 28);
                }
                using (Pen pen = new Pen(Color.FromArgb(16, 185, 129), 3.2F))
                {
                    pen.StartCap = LineCap.Round;
                    pen.EndCap = LineCap.Round;
                    pen.LineJoin = LineJoin.Round;
                    g.DrawLines(pen, new Point[] { new Point(7, 8), new Point(16, 25), new Point(25, 8) });
                }
            }
            return Icon.FromHandle(bmp.GetHicon());
        }

        private static void OpenDashboard(int port)
        {
            string url = "http://127.0.0.1:" + port;
            try
            {
                string edge1 = Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.ProgramFilesX86), "Microsoft\\Edge\\Application\\msedge.exe");
                string edge2 = Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.ProgramFiles), "Microsoft\\Edge\\Application\\msedge.exe");
                string edge = File.Exists(edge1) ? edge1 : (File.Exists(edge2) ? edge2 : null);
                if (edge != null)
                {
                    Process.Start(edge, "--app=" + url + " --window-size=1220,820");
                    return;
                }
            }
            catch { }
            try { Process.Start(url); } catch { }
        }

        [STAThread]
        public static void Main()
        {
            Application.EnableVisualStyles();
            Application.SetCompatibleTextRenderingDefault(false);

            string downloadsDir = Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.UserProfile), "Downloads", "ValyrianBoost");
            Directory.CreateDirectory(downloadsDir);

            Engine engine = new Engine("", downloadsDir, DefaultPort);
            Thread serverThread = new Thread(delegate()
            {
                try { engine.Start(); } catch { }
            });
            serverThread.IsBackground = true;
            serverThread.Start();

            NotifyIcon tray = new NotifyIcon();
            tray.Icon = CreateValyrianIcon();
            tray.Text = "ValyrianBoost — Multi-Stream Download Accelerator";
            tray.Visible = true;

            ContextMenuStrip menu = new ContextMenuStrip();
            menu.Items.Add("Open ValyrianBoost Dashboard", null, delegate { OpenDashboard(DefaultPort); });
            menu.Items.Add("Open Downloads Folder", null, delegate { try { Process.Start("explorer.exe", downloadsDir); } catch { } });
            menu.Items.Add(new ToolStripSeparator());
            menu.Items.Add("Exit ValyrianBoost", null, delegate
            {
                tray.Visible = false;
                engine.Stop();
                Application.Exit();
            });
            tray.ContextMenuStrip = menu;
            tray.DoubleClick += delegate { OpenDashboard(DefaultPort); };

            OpenDashboard(DefaultPort);
            tray.ShowBalloonTip(2000, "ValyrianBoost is running", "Double-click the emerald V tray icon anytime to reopen.", ToolTipIcon.Info);

            Application.Run();
        }
    }

}
