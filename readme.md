# US Visa Appointment Bot — Code Review & Architecture Analysis

**File:** `nothang-etl.js`  
**Type:** Hybrid ETL Polling Bot — Puppeteer-based, Node.js  
**Purpose:** Continuously monitors US visa appointment slots and automatically books the first available date within a configured target range.

---

## Table of Contents

1. [System Overview](#system-overview)
2. [ETL Architecture](#etl-architecture)
3. [Method Reference](#method-reference)
4. [Key Strengths](#key-strengths)
5. [Critical Bugs](#critical-bugs)
6. [Proposed Alternative Architecture](#proposed-alternative-architecture)
7. [Technical Deep-Dives](#technical-deep-dives)

---

## System Overview

The bot combines two design philosophies:

- **Speed layer** — Fire-and-forget polling at a constant 240 CPM (calls per minute), identical to the simpler `nothang.js` baseline
- **Intelligence layer** — Full ETL pipeline that transforms raw API responses into availability windows, change diffs, volatility scores, and trend signals, without ever slowing the poll rate

The result is that the bot never misses a slot because of analysis overhead: intelligence runs in parallel, speed never yields.

**Tech stack:** Node.js · Puppeteer (headless Chrome) · Oxylabs rotating proxy · Telegram Bot API · `.env` configuration

---

## ETL Architecture

```
┌─────────────┐     ┌───────────────┐     ┌──────────────────┐
│   EXTRACT   │────▶│   TRANSFORM   │────▶│      LOAD        │
│             │     │               │     │                  │
│ Fire-and-   │     │ • Date parse  │     │ book  → instant  │
│ forget API  │     │ • Range filter│     │ alert → Telegram │
│ calls at    │     │ • Window build│     │ monitor → loop   │
│ 240 CPM     │     │ • Diff detect │     │                  │
│             │     │ • Volatility  │     │ Speed: CONSTANT  │
│ ETag + 304  │     │ • Trend score │     │ (ETL never       │
│ optimization│     │               │     │  throttles CPM)  │
└─────────────┘     └───────────────┘     └──────────────────┘
```

### Extract Layer

- Fires a non-blocking `fetch()` inside the Puppeteer browser context every cycle
- Uses **ETag / `If-None-Match` conditional requests** by default — server returns `304 Not Modified` at ~95% of requests, near-zero bandwidth cost
- Every 500th request forces a **cache-bust** (`?_=<timestamp>`) to bypass any CDN or proxy cache and obtain a fresh `200` with a new ETag baseline
- ETags are captured **Node-side** via `page.on('response')` and passed directly as a parameter to `page.evaluate()` — this eliminates the async race condition that would occur if the ETag were injected back into the browser window asynchronously

### Transform Layer

Each `200` response is processed through a multi-step pipeline:

| Step | Output |
|------|--------|
| Date parsing | Sorted array with `daysFromNow`, `businessDay` |
| Range filtering | Slots matching `START_DATE` → `END_DATE` |
| Window building | Contiguous availability blocks (≤3-day gap = same window) |
| Monthly density | Slot count per calendar month |
| Gap analysis | Gaps > 3 days flagged (weekends are expected) |
| Change detection | Diff against last snapshot: `appeared[]`, `disappeared[]` |
| Volatility scoring | Exponential moving average (0.0–1.0) of change frequency |
| Trend analysis | Is the earliest date moving closer or further over last 5 snapshots? |

`304` responses short-circuit the transform entirely — the previous result is returned as-is, keeping volatility and trend calculations clean.

### Load Layer (Decision Engine)

Three possible decisions, evaluated in priority order:

| Priority | Condition | Action |
|----------|-----------|--------|
| 1 | `status === TARGET_IN_RANGE` | `book` — triggers `performBooking()` immediately |
| 2 | `changeDetected === true` | `alert` — Telegram notification, full speed maintained |
| 3 | Default | `monitor` — status line logged, loop continues |

The Load layer **never adjusts CPM**. It is a pure decision function, not a throttle.

---

## Method Reference

### Critical Methods — Bot does not function without these

| Method | Layer | Lines | Role |
|--------|-------|-------|------|
| `fireExtract(page)` | Extract | ~58 | Core polling engine. Fires non-blocking API request with ETag header. Handles cache-bust every 500th cycle. Passes `capturedETag` as a direct parameter to avoid race conditions. |
| `readExtract(page)` | Extract | ~35 | Reads `window.__etlRaw` from previous request. Tracks HTTP status (`304` / `200` / `-1`). Updates rolling 200-request ETag efficiency window. |
| `transform(extraction)` | Transform | ~90 | Converts raw date array into full availability model. Short-circuits on `304`. Runs date parsing, range filter, window builder, diff, volatility, and trend. |
| `load(transformed)` | Load | ~35 | Decision engine. Returns `{ action: 'book' \| 'alert' \| 'monitor' }`. Never modifies poll speed. |
| `performBooking(page, date)` | Action | ~65 | Fetches available times, sets DOM date/time fields, submits form, clicks confirm. Up to 3 attempts. Treats `context destroyed` error as a successful booking signal. |
| `runETL()` | Main | ~220 | Orchestrates the full lifecycle: browser launch, proxy auth, ETag setup, login, navigation, ETag priming, and the main infinite polling loop with cookie reset and health checks. |

### Important Methods — Session reliability and recovery

| Method | Role |
|--------|------|
| `setupETagInterceptor(page)` | Attaches `page.on('response')` listener to capture ETag headers Node-side, since browser `fetch()` cannot read `ETag` due to CORS restrictions |
| `login(page)` | Fills credentials, handles policy checkbox, `Promise.all` navigation guard, and error modal dismissal |
| `navigateToAppointmentPage(page)` | Navigates to the appointment form, selects the target city, and extracts `scheduleId`, `facilityId`, and `csrfToken` from the live page |

### Supporting Helpers

`buildWindows()` · `computeDiff()` · `updateVolatility()` · `updateTrend()` · `extractTimes()` · `getDelay()` · `printStatus()` · `sendTelegram()` · `log()` · `ProxyHttpClient` · signal handlers

---

## Key Strengths

**1. ETL Separation of Concerns**  
Extract, Transform, and Load are fully decoupled pure functions. Each layer can be unit-tested independently by injecting mock data. A change to volatility scoring does not touch polling logic.

**2. ETag Conditional Request Optimization**  
`setupETagInterceptor` + `capturedETag` correctly works around the CORS restriction that prevents browser-side `fetch()` from reading `ETag` headers. Node captures it from the real HTTP response and injects it as a direct parameter — not via `window.__etlETag` — eliminating the async race condition that previously caused 304 rate degradation.

**3. Periodic Cache-Busting**  
Every 500th request forces a unique URL (`?_=<timestamp>`) to verify that intermediate CDN or proxy caches are not serving stale data. This gives a fresh `200` baseline and a new ETag to anchor the next 499 conditional requests.

**4. Session Degradation Awareness**  
Cookie reset is triggered at 1,000 cycles — deliberately before the observed ~1,200-cycle window where server-side ETag honoring degrades. This reflects real operational knowledge of the target server's behavior, not just standard session hygiene.

**5. Constant CPM Design**  
Unlike adaptive bots that slow down during quiet periods, this bot holds 240 CPM regardless of availability state. ETL intelligence informs *what to do*, never *how fast to run*. This guarantees no missed opening during any transient quiet window.

**6. Graceful Booking Detection**  
`performBooking()` correctly interprets `context destroyed` or `target closed` Puppeteer errors as a strong positive signal — the page navigated away as a result of a successful form submission.

---

## Critical Bugs

### Bug 1 — `window.__etlRaw` is never cleared between cycles

**Problem:** If a request fails or is still pending, the browser window retains the previous cycle's data. The next `readExtract()` call reads stale data as if it were fresh, causing false change-detection alerts and incorrect diffs.

**Fix:**
```javascript
// In fireExtract(), clear the result before firing
page.evaluate(() => {
    window.__etlRaw = null;
    window.__etlStatus = null;
    window.__etlTime = null;
});
```
Or add a cycle ID guard — only accept results whose cycle ID matches the current cycle.

---

### Bug 2 — `ProxyHttpClient` does not route through the proxy

**Problem:** The constructor stores `proxyHost`, `proxyPort`, and `proxyAuth` but `request()` calls `http.request(url, ...)` directly, bypassing all proxy configuration entirely. Telegram notifications are sent via the host machine's direct IP, not through Oxylabs.

**Fix:** Implement an HTTP CONNECT tunnel for HTTPS targets, or replace with `https-proxy-agent` / `node-fetch` with a proxy agent:
```javascript
const { HttpsProxyAgent } = require('https-proxy-agent');
const agent = new HttpsProxyAgent(`http://${username}:${password}@${host}:${port}`);
fetch(url, { agent });
```

---

### Bug 3 — `lastLatency` measures the wrong interval

**Problem:** `lastLatency` is computed as `Date.now() - lastRequestTime` inside `readExtract()`, but `lastRequestTime` is set when `fireExtract()` fires (previous cycle). The measurement captures the time between firing one request and reading the result of a different request — not the actual network round-trip time of any single request.

**Fix:** Attach a `requestId` or `firedAt` timestamp to each cycle and match it to the corresponding response read.

---

### Bug 4 — `runETL()` uses recursive restarts, risking stack overflow

**Problem:** Every crash recovery path calls `return runETL()`, creating a new call frame on the Node.js stack. After many restarts (network issues, repeated crashes), this will eventually exhaust the call stack.

**Fix:** Use a top-level loop with `await` instead of recursion:
```javascript
async function main() {
    while (true) {
        try { await runETL(); }
        catch (e) {
            log(`Restarting in 10s: ${e.message}`, 'ERR');
            await sleep(10000);
        }
    }
}
main();
```

---

### Bug 5 — No HTTP 429 handling

**Problem:** If the server returns `429 Too Many Requests`, the bot continues at full 240 CPM. This guarantees session ban escalation rather than graceful backoff.

**Fix:** Detect `429` in `readExtract()` and apply exponential backoff:
```javascript
if (result.status === 429) {
    backoffMs = Math.min(backoffMs * 2, 30000); // cap at 30s
    await sleep(backoffMs);
    sendTelegram('⚠️ 429 received — backing off');
} else {
    backoffMs = 250; // reset on success
}
```

---

### Bug 6 — Duplicate field in Telegram 2-minute status update

**Problem:** The `sendTelegram()` call in the main loop sends `📈 Vol: ... | Trend: ...` twice in the same message body (lines are duplicated).

**Fix:** Remove the second occurrence of the volatility/trend line from the template literal.

---

## Proposed Alternative Architecture

The core insight: **Puppeteer is architectural overkill for a JSON API polling task.**

Puppeteer loads a full Chromium browser (~200–500 MB RAM) to execute what is ultimately a single `GET` request to a JSON endpoint. Each `page.evaluate()` round-trip adds 50–200 ms of IPC overhead. The browser is only required to maintain a session cookie and issue authenticated requests — both of which a plain HTTP client can do directly.

### Recommended Stack

| Component | Current | Proposed |
|-----------|---------|----------|
| HTTP client | Puppeteer (full Chromium) | Native `http2` module or `undici` |
| Session | Browser cookie jar | `Set-Cookie` header captured from login `POST` |
| Polling | `page.evaluate()` + `window.__etl*` globals | Direct `http2.request()` in Node |
| CPM | 240 (browser overhead limits headroom) | 300+ (easily achievable at 5 req/s) |
| RAM | ~300–500 MB | ~15–25 MB |
| Latency per request | 50–200 ms | 5–20 ms |

### Key Design Changes

**1. Direct HTTP/2 client — no browser**
```javascript
const http2 = require('http2');
const session = http2.connect('https://ais.usvisa-info.com');
// One TCP connection, multiplexed requests, HTTP/2 header compression
```

**2. Cookie-based authentication**
```javascript
// POST /users/sign_in → extract Set-Cookie header → reuse on every poll
const cookies = await login(); // returns cookie string
// Refresh silently before expiry (~30–60 min window)
```

**3. Session encapsulated in a class**
```javascript
class VisaSession {
    constructor(email, password) { /* ... */ }
    async login() { /* POST, capture cookie */ }
    async refreshIfNeeded() { /* check expiry, re-login in background */ }
    async pollDays(scheduleId, facilityId) { /* GET /days/*.json */ }
}
```

**4. HTTP 429 backoff built in from the start**
```javascript
async function pollWithBackoff(session, state) {
    const res = await session.pollDays(...);
    if (res.status === 429) return backoff(state);
    if (res.status === 304) return { ...state.last, cached: true };
    return transform(await res.json());
}
```

**5. Top-level loop, no recursion**
```javascript
async function main() {
    while (true) {
        try { await runBot(); }
        catch (e) { await sleep(10_000); }
    }
}
```

**Expected results:** 300+ CPM from a single account, no proxy required, ~20 MB RAM, fully unit-testable without a browser, 50-80% less code.

---

## Technical Deep-Dives

### ETag / Conditional Requests

An ETag is a server-generated opaque identifier for a specific version of a resource. The client stores it and sends `If-None-Match: <etag>` on subsequent requests. If the resource has not changed, the server returns `304 Not Modified` with no body — effectively a free "nothing changed" confirmation. In this codebase, ~95% of requests at 240 CPM become 304s, reducing server load and bandwidth to near zero for the vast majority of cycles.

**Why ETags cannot be read by browser `fetch()`:** The `ETag` response header is not CORS-exposed by default. `fetch()` inside a browser context cannot read it. The workaround here — intercepting it from Puppeteer's Node-side `page.on('response')` listener — is correct and the standard solution for this constraint.

### Fire-and-Forget Pattern

Fire-and-forget means a request is dispatched without `await`, and its result is read in a subsequent iteration. This prevents any single slow or failed request from blocking the main loop and degrading CPM. The trade-off is that on any given iteration, the result being read belongs to the *previous* request, not the current one — a one-cycle lag. The stale `window.__etlRaw` bug (Bug 1) is the main risk this pattern introduces.

### HTTP/1.1 vs HTTP/2

HTTP/1.1 supports one in-flight request per TCP connection. High CPM requires opening multiple parallel connections, which increases the number of distinct connection events visible to the server. HTTP/2 supports multiplexing — multiple requests share a single TCP connection concurrently. For a single-account poller, this means 10–20 simultaneous requests over one connection, lower latency from connection reuse, and a profile that resembles a normal browsing session more closely than repeated parallel TCP opens.

### Session Degradation

Observation from production use: the target server stops honoring `If-None-Match` conditionals after approximately 1,200 requests from the same session. The bot resets cookies at 1,000 cycles (`COOKIE_RESET_CYCLES`) to stay ahead of this degradation window. After each reset, an ETag priming request is made synchronously before the fire-and-forget loop resumes, so the new session enters the 304 chain immediately rather than wasting cycles on uncached requests.

### Global Mutable State

`scheduleId`, `facilityId`, `capturedETag`, `etlStats`, and `store` are all module-level globals. This prevents multiple simultaneous bot instances in the same process, makes unit testing require module-level mocking, and creates invisible dependencies between functions. The recommended fix is to encapsulate all session and state fields into a `BotState` object passed as a parameter through the call chain — enabling multiple instances, clean test isolation, and explicit data flow.

---

*Review prepared for technical assessment purposes. Code: `nothang-etl.js`. Architecture: Hybrid ETL + Puppeteer polling bot.*