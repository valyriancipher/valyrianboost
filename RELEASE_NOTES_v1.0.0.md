## ValyrianBoost v1.0.0 — Initial Release

Zero-dependency Windows 10/11 multi-stream HTTP Range download accelerator & link stabilizer.

### Highlights
- **1–16 Parallel Range Streams:** Splits direct HTTP/HTTPS downloads into concurrent byte ranges to bypass per-connection server caps.
- **Hardened Localhost Server:** Strict same-origin `POST` validation (`Origin` + `Sec-Fetch-Site`) with wildcard CORS removed.
- **Bug-Free Resume & Concurrency:** Safe non-Range pause/resume (clean byte-0 restart instead of file corruption), thread-safe segment snapshots, and persistent `FileStream` handles per download.
- **Live Telemetry Dashboard:** Real-time raw vs. stabilized throughput canvas chart, link latency/jitter probe, and built-in offline `1× vs N×` loopback benchmark.

### How to Run
Extract the release archive, open `app/`, and double-click `Start-ValyrianBoost.bat`.
