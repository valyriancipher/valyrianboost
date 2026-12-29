# ValyrianBoost

**Multi-stream HTTP Range download accelerator & link stabilizer for Windows 10/11.**

ValyrianBoost splits direct HTTP/HTTPS downloads into up to **16 parallel Range streams** with RAM write buffering, byte-exact auto-resume retries, and a live local telemetry dashboard—with zero external installs required.

- **Creator:** [valyriancipher](https://github.com/valyriancipher)
- **Ecosystem:** [valyriancipher.github.io](https://valyriancipher.github.io/)
- **Support:** [Buy Me a Coffee](https://www.buymeacoffee.com/valyriancipher)

## Quick Start (Windows 10 / 11)

1. Download the `v1.0.0` release zip and extract it.
2. Open the `app/` folder and double-click **`Start-ValyrianBoost.bat`**.
3. Your browser opens automatically at `http://127.0.0.1:8787`.

## Key Features & Hardening (v1.0.0)

- **1–16 Parallel Range Streams:** Probes `Content-Range` / `Accept-Ranges` and downloads chunks concurrently to bypass per-connection server throttling.
- **3 Stabilizer Modes:** Real-Time (2 streams / 256 KB), Balanced (6 streams / 2 MB), and Max Burst (12 streams / 8 MB), plus custom sliders.
- **Persistent File Handles & RAM Buffering:** Buffers incoming bytes in RAM before flushing via a single synchronized `FileStream` per job to avoid disk churn.
- **Safe Pause/Resume:** Resumes Range-capable servers from exact byte offsets, and cleanly resets non-Range servers to byte 0 to prevent file corruption.
- **Hardened Localhost Security:** Binds strictly to `127.0.0.1`, removes wildcard CORS, and rejects cross-origin `POST` requests (`Origin` + `Sec-Fetch-Site` validation).
- **Offline 1× vs N× Benchmark:** Built-in throttled loopback benchmark to test multi-stream acceleration anytime.

## License

MIT License — see [LICENSE](LICENSE).
