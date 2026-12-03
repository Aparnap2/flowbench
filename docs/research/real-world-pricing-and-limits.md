# Real-world pricing, rate limits, and failure economics

_Research date: 2026-12-03 (UTC). Currency: USD unless stated. FX from the ECB
reference rate dated 2026-12-02: **1 EUR = 1.0856 USD**._

This document supports task 0.2. It answers one question: *what do the external
dependencies of a lead-enrichment + CRM-sync workflow actually cost, and what
limits change the cost?* It exists so FlowBench does not freeze invented prices
because invented prices are easier.

## How this research was done (and what it is not)

- **Primary sources only.** Every figure below comes from the vendor's own
  pricing page, product catalog, or API documentation. Aggregators and blog
  posts were not used as sources.
- **`websearch` was unavailable** (HTTP 402). Searches used DuckDuckGo's lite
  endpoint; pages were fetched directly. Pages that render prices client-side
  (Apollo, Salesforce, Hetzner) were rendered with headless Chromium and the
  rendered DOM was read. The verification log records which method was used.
- **Fetched, not remembered.** No price in this document is from training data.
- **Published ≠ billed.** List prices are public; negotiated enterprise rates,
  taxes, and regional differences are not. Nothing here is an invoice.
- **This is not a benchmark result.** Layer B numbers are economic *estimates*
  computed from published list prices. They are never mixed with measured
  benchmark runs (Layer A).

### Verification log

| Source | Method | HTTP | Used for |
|---|---|---|---|
| `peopledatalabs.com/pricing` | direct fetch | 200 | PDL plan price, credits |
| `hunter.io/pricing` | direct fetch | 200 | Hunter plan prices, credits |
| `hunter.io/api-documentation` | direct fetch | 200 | Hunter rate limits, 403/429 semantics |
| `apollo.io/pricing` | headless render | 200 | Apollo seat prices, included credits |
| `docs.apollo.io/docs/api-pricing` | direct fetch | 200 | Apollo credit consumption per endpoint |
| `docs.apollo.io/docs/rate-limits` | direct fetch | 200 | Apollo rate limits + headers |
| `docs.peopledatalabs.com/docs/rate-limiting` | direct fetch | 200 | PDL rate-limit semantics |
| `developers.hubspot.com/docs/api/usage-details` | direct fetch | 200 | HubSpot API limits, 429 behaviour |
| `legal.hubspot.com/hubspot-product-and-services-catalog` | direct fetch | 200 | HubSpot credit price ($0.010) |
| `salesforce.com/sales/pricing` | direct fetch | 200 | Salesforce seat prices |
| `developer.salesforce.com/.../salesforce-app-limits-platform-api.html` | headless render (plain fetch 403) | 200 | Salesforce API allocations |
| `zoho.com/crm/zohocrm-pricing.html` | direct fetch | 200 | Zoho CRM Plus entry price |
| `docs.n8n.io/sustainable-use-license/` | direct fetch | 200 | n8n licence cost basis |
| `digitalocean.com/pricing/droplets` | direct fetch | 200 | Droplet prices |
| `digitalocean.com/pricing/managed-databases` | direct fetch | 200 | Managed Postgres prices |
| `docs.digitalocean.com/products/billing/bandwidth/` | direct fetch | 200 | Egress overage |
| `aws.amazon.com/lightsail/pricing/` | direct fetch | 200 | Lightsail prices |
| `fly.io/docs/about/pricing/` | direct fetch | 200 | Fly Machine prices |
| `hetzner.com/cloud/regular-performance/` | headless render | 200 | Hetzner CPX02 price |
| `neon.com/pricing` | direct fetch | 200 | Neon compute/storage rates |
| `ecb.europa.eu/stats/eurofxref/eurofxref-daily.xml` | direct fetch | 200 | EUR/USD reference rate |

Two pages were **not** retrievable and are treated as unknown rather than
guessed: PDL enterprise/volume pricing, and HubSpot seat prices in USD (the
pricing page geolocated to INR and ignored a currency parameter).

---

## 1. Enrichment providers

### Published plans

| Provider | Plan | Published price | Included volume | Effective unit price | Basis |
|---|---|---|---|---|---|
| People Data Labs | Free | $0 | up to 100 credits/mo | $0 | published |
| People Data Labs | Pro | **$98/mo** (entry) | "as few as 350 credits/mo" | **$0.2800 / credit** | calculated |
| Hunter | Free | $0 | 50 credits/mo | $0 | published |
| Hunter | Starter | **$49/mo** or $408/yr | 2,000/mo or 24,000/yr | **$0.0245** monthly / **$0.0170** annual | calculated |
| Hunter | Growth | **$149/mo** or $1,248/yr | 10,000/mo or 120,000/yr | **$0.0149** monthly / **$0.0104** annual | calculated |
| Hunter | Scale | **$299/mo** or $2,508/yr | 25,000/mo or 300,000/yr | **$0.01196** monthly / **$0.00836** annual | calculated |
| Apollo | Free | $0 | 900 credits/seat/yr | $0 | published |
| Apollo | Basic | **$49/seat/mo** billed annually | 30,000 credits/seat/yr | **$0.0196 / credit** | calculated |
| Apollo | Professional | **$79/seat/mo** billed annually | 48,000 credits/seat/yr | **$0.01975 / credit** | calculated |

Quoted text:

- PDL: "Starting at $98/mo — Start with as few as 350 credits/mo."
- Hunter Starter: "$49 /month billed monthly; $408 billed yearly … 2,000 credits per month."
- Apollo Basic: "$49 Per seat per month, billed annually; 30,000 credits per seat per year."

### What one call consumes

| Provider | Consumption | Source |
|---|---|---|
| Apollo | People enrichment **1–9 credits/person** (+8 if mobile phone returned); company enrichment **1 credit**; create/update/list records **0 credits** | `docs.apollo.io/docs/api-pricing` |
| PDL | 1 credit per record retrieved; company data 1 credit | `peopledatalabs.com/pricing` |
| Hunter | "Email found · 1 credit; Email verified · 0.5 credit" | `hunter.io/pricing` |
| HubSpot (as an enrichment source) | Paid with HubSpot Credits at **$0.010/credit**; Starter/Pro/Enterprise include 500/5,000/10,000 credits | `legal.hubspot.com/.../catalog` |

**Consequence for FlowBench.** A single "enrichment call" is not a single
published unit. Apollo's 1–9 credit range means the same HTTP call can cost 9×
more depending on whether a mobile number is returned. Any cost model that
assumes one flat call price must say so.

### Retry amplification (the part most cost models miss)

All four providers charge for the *attempt that consumed data*, not for the
verified business outcome. A workflow that retries a 500 or a timeout may pay
again:

- Apollo charges only when qualifying data is returned ("charged only if
  credit-consuming data is found"), so a 500 with no data is free, but a retry
  that returns data is charged again.
- Hunter credits are consumed per found/verified result and **do not roll
  over**; a retried search is a second charge.
- HubSpot credits are charged at $0.010 per credit beyond the monthly
  allowance, invoiced in increments of 10.

So: **billable calls ≥ verified outcomes**, and the gap is the cost of failure.
FlowBench's Layer B therefore models expected billable calls, not event count.

---

## 2. CRM providers

### Published plans

| Provider | Plan | Published price | API cost |
|---|---|---|---|
| Salesforce | Free Suite | $0/user/mo | included |
| Salesforce | Starter Suite | **$25/user/mo** | included |
| Salesforce | Pro Suite | **$100/user/mo** | included |
| Zoho | CRM Plus | **from $20/user/mo** | included |
| HubSpot | Customer Platform | seats (USD not captured; page rendered INR) | included; rate-limited |

The important finding is structural: **CRM pricing is primarily seat-based,
with no published per-call fee for record writes.** HubSpot additionally meters
*credits* for listed AI/enrichment features at $0.010/credit; its API docs
govern record calls by rate limit rather than per-call billing. The HubSpot
credit *rate sheet* lists which features consume credits, but it was not
retrieved, so a per-write charge cannot be fully ruled out. Apollo's API docs
state the distinction explicitly: "Endpoints that create, update, list, or
manage records consume 0 credits."

**Consequence for FlowBench.** Layer A must not invent a per-call CRM price to
make the ledger look complete. It records `crm_per_call = 0` as
`not_applicable` ("no published per-call fee"), not as a measured zero cost. The
seat cost is real and is modelled in Layer B as a fixed monthly cost, amortised
over the run.

---

## 3. Rate limits

| Provider | Scope | Limit | Exhausted response | Headers |
|---|---|---|---|---|
| Apollo | Free: all endpoints | 50/min, 200/hr, 600/day | 429 | `x-rate-limit-*`, `x-minute/hourly/24-hour-requests-left`, `retry-after` |
| Apollo | Basic / Professional | 200/min, 400/hr, 2,000/day | 429 | same |
| Apollo | Organization | 200/min, 600/hr, 6,000/day | 429 | same |
| Apollo | Enrichment (paid) | 1,000/min, no hourly, no daily | 429 | same |
| Apollo | Enrichment (free) | 50/min (20 bulk), 200/hr (100 bulk), 600/day | 429 | same |
| HubSpot | Private app, Free/Starter | **100 per 10 s per app** + **250,000/day per account** | 429 | `X-HubSpot-RateLimit-Daily`, `-Interval-Milliseconds`, `-Max`, `-Remaining` |
| HubSpot | Private app, Professional | 190 per 10 s + 625,000/day | 429 | same |
| HubSpot | Private app, Enterprise | 190 per 10 s + 1,000,000/day | 429 | same |
| HubSpot | Public OAuth app | 110 per 10 s per account | 429 | same |
| PDL | Per API key, per endpoint | fixed window; value from dashboard (docs example: 100/min) | **429** (rate) / **402** (credits) | `x-ratelimit-limit/-remaining/-reset`, `x-totallimit-*` |
| Hunter | Combined Enrichment / Domain Search | 15/s and 500/min | 403 (rate) / 429 (usage) | not documented on page |
| Hunter | Discover | 5/s and 50/min | 403 / 429 | not documented on page |
| Salesforce | Org-wide | 100,000 + (licenses × 1,000)/24 h (Enterprise); Developer 15,000/org/24 h; Unlimited/Performance 100,000 + (licenses × 5,000) | not specified on the page | none described |

Notes that matter:

- **HubSpot's `Retry-After` is not documented** on the usage page. Apollo's is,
  and PDL's uses the response code to distinguish rate limit (429) from
  exhausted credits (402). A generic retry implementation that assumes
  `Retry-After` everywhere is wrong.
- **Hunter uses 403 for rate limiting**, not 429. A retry policy keyed only on
  429 will not retry Hunter at all.
- PDL's own docs say the per-key limit is visible in the dashboard, not
  published as a universal number. It is recorded as *unknown* here rather than
  copied from the doc's illustrative "100 requests per minute".

### Queueing is a cost, not just latency

At Apollo's free tier (50/min) a 10,000-event run needs at least 200 minutes of
API time before retries. At 1,000/min (paid enrichment) the same run needs
10 minutes. Rate limits therefore change wall-clock time, and wall-clock time is
what FlowBench charges for infrastructure. Layer B computes this explicitly
(`queue_delay_seconds`).

---

## 4. Infrastructure

### VPS / container compute

| Provider | Specification | Price | Hourly (derived) | Source |
|---|---|---|---|---|
| DigitalOcean | 512 MiB, 1 vCPU, 10 GiB SSD, 500 GiB transfer | $4.00/mo | $0.00595 | droplets |
| DigitalOcean | 1 GiB, 1 vCPU, 25 GiB | $6.00/mo | $0.00893 | droplets |
| DigitalOcean | 2 GiB, 2 vCPU, 60 GiB | $18.00/mo | $0.02679 | droplets |
| DigitalOcean | **4 GiB, 2 vCPU, 80 GiB** | **$24.00/mo** | **$0.03571** | droplets |
| AWS Lightsail | 0.5 GiB, 2 vCPU, 20 GiB, 1 TB | $5.00/mo | — | Lightsail |
| AWS Lightsail | 1 GiB, 2 vCPU, 40 GiB, 2 TB | $7.00/mo | — | Lightsail |
| AWS Lightsail | 4 GiB, 2 vCPU, 80 GiB, 4 TB | $24.00/mo | — | Lightsail |
| Fly.io | shared-cpu-1x, 256 MB | $2.19/mo | — | Fly pricing |
| Fly.io | shared-cpu-1x, 1 GB | $6.70/mo | — | Fly pricing |
| Fly.io | shared-cpu-2x, 2 GB | $13.39/mo | — | Fly pricing |
| Hetzner | CPX02: 1 AMD vCPU, 1 GB, 20 GB NVMe (excl. VAT) | €5.49/mo | €0.0088 | cloud/regular-performance |
| Hetzner | CPX02, alternate location | €6.49/mo | — | cloud/regular-performance |

DigitalOcean's hourly rates are published, so they are used directly rather
than derived from the monthly cap. Hetzner's page states "Your server's bill
will never exceed its monthly price cap."

### Managed PostgreSQL

| Provider | Specification | Price | Source |
|---|---|---|---|
| DigitalOcean | 1 GiB RAM, 1 vCPU, 10–30 GiB storage | **$15.15/mo** ($0.02254/hr) + **$0.215/GiB-mo** | managed-databases |
| DigitalOcean | 2 GiB RAM, 1 vCPU | $30.45/mo ($0.04531/hr) | managed-databases |
| Neon | Serverless: **$0.106/CU-hr**, **$0.35/GB-mo** | usage-based; page shows "typical spend $15/mo" for intermittent 1 GB | pricing |

Neon's $0.106/CU-hr is ~$77/mo if one CU runs continuously
(`0.106 × 730`), which is *not* the same product as a $15/mo typical bill. The
difference is workload shape, not a discount.

### Network

- DigitalOcean: each Droplet includes outbound transfer; beyond the pooled
  allowance, **$0.01/GiB** outbound; inbound free.
- Hetzner: EU cloud servers include ≥20 TB traffic. The page's overage sentence
  renders as "€1.00 per hour" for each additional TB, which is almost certainly
  a template bug (per-TB pricing shown as per-hour). **Recorded as ambiguous and
  not used in calculations.**

---

## 5. Licence cost

n8n: the Sustainable Use License grants "the free right to use, modify, create
derivative works, and redistribute" for "your own internal business purposes or
for non-commercial or personal use." FlowBench's use is internal benchmarking,
so **$0 licence cost is a documented decision, not an assumption**. Python,
FastAPI, PostgreSQL, and Mockoon are open source; no licence fee is modelled.

---

## 6. Layer A — controlled benchmark (deterministic)

Layer A is `configs/cost-model.yaml`. It is intentionally small and stable. Each
value carries provenance (`configs/cost-model.yaml → provenance`).

| Field | Value | Kind | Basis |
|---|---|---|---|
| `api.enrichment_per_call` | $0.0196 | calculated | Apollo Basic annual: $49×12 / 30,000 credits |
| `api.crm_per_call` | $0.00 | not_applicable | No published per-call fee for CRM record writes |
| `api.notification_per_call` | $0.00 | not_applicable | Feature disabled in MVP |
| `api.llm_per_1k_tokens` | $0.00 | not_applicable | LLMs excluded from MVP |
| `infrastructure.implementation_container_hour` | $0.03571 | published | DigitalOcean 4 GiB / 2 vCPU hourly |
| `infrastructure.postgres_hour` | $0.02254 | published | DigitalOcean Managed PG 1 GiB hourly |
| `infrastructure.mockoon_container_hour` | $0.00595 | published | DigitalOcean 512 MiB hourly |
| `infrastructure.crm_container_hour` | $0.00595 | published | DigitalOcean 512 MiB hourly |
| `human.intervention_hour` | $60.00 | estimated | Internal planning assumption |
| `human.maintenance_hour` | $75.00 | estimated | Internal planning assumption |

**Why $0.0196 for enrichment and not $0.28 (PDL)?** Both are real. The
benchmark needs one deterministic default; Layer B shows the sensitivity. The
default is the cheapest published per-credit rate among providers with an
accessible unit price (Apollo Basic annual prepay). A reader who disagrees can
re-price without re-running: raw usage is stored separately.

**Why CRM = $0?** Because inventing a per-call CRM fee would be an arbitrary
number. The seat cost is real, but it is a monthly fixed cost. Layer B adds it.
Layer A records the absence honestly instead of hiding a guess inside it.

---

## 7. Layer B — real-world economic modelling

Inputs: `configs/real-world.yaml`. Output: `python -m flowbench.config economics`.
These are estimates, not measurements.

### Formula

```
expected_calls_per_event = 1 + f + f² + … + f^(attempts-1)      # f = transient failure rate
billable_calls           = events × expected_calls_per_event

api_cost        = billable_calls × unit_price
queue_seconds   = max(0, (billable_calls − rpm) / rpm × 60)     # rpm = published limit
run_hours       = max(declared_run_hours, queue_seconds / 3600)
infra_cost      = run_hours × infra_hourly
crm_seat_cost   = seat_monthly × (run_hours / 730)
human_cost      = (human_minutes / 60) × human_hourly
recovery_cost   = declared recovery minutes × human_hourly      # 0 unless logged
verified        = events × verified_outcome_rate

total_cost_per_verified_outcome = (api + infra + crm_seat + human + recovery) / verified
                                 → null when verified = 0
```

`retry_cost` is a *subset* of `api_cost` (attempts > 1) and is never added.

### Illustrative results (1,000 events, 5% transient failure, 3 attempts)

Expected calls per event = 1.0525 → **1,052.5 billable calls**.

| Scenario | Unit price | API | Infra (0.5 h) | CRM seat (0.5 h) | Cost / verified @ 95% |
|---|---|---|---|---|---|
| Apollo Basic | $0.0196 | $20.6290 | $0.0179 | $0.0685 | **$0.0218** |
| Hunter Starter (monthly) | $0.0245 | $25.7863 | $0.0179 | $0.0685 | **$0.0272** |
| PDL Pro | $0.2800 | $294.7000 | $0.0179 | $0.0685 | **$0.3103** |

The spread is **14×** between the cheapest and most expensive published
enrichment rate for the same logical operation. That is the finding worth
publishing; the runner-up finding is that infrastructure is a rounding error at
this workload size while retry amplification is not.

### Rate-limit impact (Apollo)

| Tier | Limit | 1,052 calls take | Queue delay |
|---|---|---|---|
| Free | 50/min | ≥ 21.1 min | **+20.1 min** over the first minute |
| Basic | 200/min | ≥ 5.3 min | **+4.3 min** |
| Paid enrichment | 1,000/min | ≥ 1.1 min | **+0.1 min** |

At 10,000 events the free tier needs ≥ 210 minutes. The cost of that queueing is
mostly latency and infra time, not API spend — and it is invisible in a cost
model that ignores rate limits.

---

## 8. Unknowns and limits of this research

Explicitly **not** verified:

1. **PDL enterprise/volume pricing** — contact-sales only.
2. **HubSpot seat prices in USD** — the page geolocated to INR (₹) and ignored
   `?currency=USD`. Credit price ($0.010) is verified; seats are not.
3. **Salesforce API Call Add-On pricing** — referenced but not listed publicly.
4. **Salesforce per-second burst limits** — the API allocation page describes
   24-hour totals only.
5. **PDL per-key numeric rate limit** — account-specific; docs give only an
   example.
6. **Whether PDL bills for no-match lookups** — not stated on the pricing page.
7. **Hunter rate-limit headers** — not documented on the API page.
8. **Hetzner IPv4 add-on and traffic overage** — present on the page but
   rendered ambiguously; excluded.
9. **Taxes, VAT, regional price differences, annual prepay discounts beyond
   those shown.**
10. **Mockoon and n8n hosting overhead** — measured by FlowBench, not researched
    here.

Anything not listed as published above is an assumption and is labelled as such
in the configuration. Where a value could not be verified, the configuration
uses `null`/`not_applicable` and the report prints "unknown" rather than a
fabricated number.

---

## 9. What FlowBench will and will not claim

**Will claim:** "Under config X, implementation A produced N independently
verified outcomes at a modelled cost of $Y per outcome, using published list
prices dated 2026-12-03, with retry amplification measured from call logs."

**Will not claim:** "n8n is cheaper than Python", "this saves 40%", or any
comparison that mixes simulated API calls with real vendor invoices.

Layer A measures the engineering. Layer B estimates the economics. The reports
keep them separate.

---

## Appendix: canonical source URLs

Every `sources` entry in `configs/cost-model.yaml` and `configs/real-world.yaml`
must appear verbatim below. `tests/test_config.py` enforces this, so a
configuration value cannot cite a source that the evidence document does not
contain.

- https://www.peopledatalabs.com/pricing
- https://docs.peopledatalabs.com/docs/rate-limiting
- https://hunter.io/pricing
- https://hunter.io/api-documentation
- https://www.apollo.io/pricing
- https://docs.apollo.io/docs/api-pricing
- https://docs.apollo.io/docs/rate-limits
- https://developers.hubspot.com/docs/api/usage-details
- https://legal.hubspot.com/hubspot-product-and-services-catalog
- https://www.salesforce.com/sales/pricing/
- https://developer.salesforce.com/docs/platform/salesforce-app-limits-cheatsheet/guide/salesforce-app-limits-platform-api.html
- https://www.zoho.com/crm/zohocrm-pricing.html
- https://www.digitalocean.com/pricing/droplets
- https://www.digitalocean.com/pricing/managed-databases
- https://docs.digitalocean.com/products/billing/bandwidth/
- https://aws.amazon.com/lightsail/pricing/
- https://fly.io/docs/about/pricing/
- https://www.hetzner.com/cloud/regular-performance/
- https://neon.com/pricing
- https://www.ecb.europa.eu/stats/eurofxref/eurofxref-daily.xml

