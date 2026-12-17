// ATS fingerprinting for careers-page discovery.
//
// Detection is deliberately conservative:
//   1. The final URL host is the strongest signal.
//   2. A link in the page body pointing at a known ATS host is next.
//   3. A distinctive hostname string in the body is a weaker fallback.
//   4. "custom" is a careers page on the employer's own domain with no ATS.
//
// Board keys are only extracted when the URL pattern is unambiguous. A Workday
// triple (tenant|instance|site) is never inferred from a tenant name alone.

const ATS_HOSTS = {
  greenhouse: (h) => /(^|\.)greenhouse\.io$/.test(h),
  lever: (h) => /(^|\.)lever\.co$/.test(h),
  ashby: (h) => /(^|\.)ashbyhq\.com$/.test(h),
  workday: (h) => /(^|\.)myworkdayjobs\.com$/.test(h) || /(^|\.)myworkdaysite\.com$/.test(h) || /(^|\.)workday\.com$/.test(h),
  icims: (h) => /(^|\.)icims\.com$/.test(h),
  bamboohr: (h) => /(^|\.)bamboohr\.com$/.test(h),
  paylocity: (h) => /(^|\.)paylocity\.com$/.test(h),
  join: (h) => /(^|\.)join\.com$/.test(h),
  workable: (h) => /(^|\.)workable\.com$/.test(h),
  smartrecruiters: (h) => /(^|\.)smartrecruiters\.com$/.test(h),
  jobvite: (h) => /(^|\.)jobvite\.com$/.test(h),
  taleo: (h) => /(^|\.)taleo\.net$/.test(h),
  phenom: (h) => /(^|\.)phenompeople\.com$/.test(h),
};

const ATS_ORDER = Object.keys(ATS_HOSTS);

// Distinctive strings, used only when host detection and link extraction miss.
const BODY_MARKERS = [
  ["greenhouse", /(?:boards|job-boards|boards\.eu)\.greenhouse\.io|greenhouse\.io\/embed|grnh\.se/i],
  ["lever", /jobs\.(?:eu\.)?lever\.co|lever\.co\/[a-z0-9-]+\/apply/i],
  ["ashby", /jobs\.ashbyhq\.com|ashbyhq\.com\/[a-z0-9-]+/i],
  ["workday", /myworkdayjobs\.com|myworkdaysite\.com/i],
  ["icims", /[a-z0-9-]+\.icims\.com/i],
  ["bamboohr", /[a-z0-9-]+\.bamboohr\.com/i],
  ["paylocity", /recruiting\.paylocity\.com|paylocity\.com\/recruiting/i],
  ["join", /join\.com\/companies\//i],
  ["workable", /apply\.workable\.com|[a-z0-9-]+\.workable\.com/i],
  ["smartrecruiters", /careers\.smartrecruiters\.com|smartrecruiters\.com\/[a-z0-9-]+/i],
  ["jobvite", /jobs\.jobvite\.com/i],
  ["taleo", /[a-z0-9-]+\.taleo\.net/i],
  ["phenom", /phenompeople\.com|phenom\.cloud/i],
];

const RESERVED_SUBDOMAINS = new Set([
  "www", "api", "app", "apps", "login", "auth", "careers", "career", "jobs",
  "job", "recruiting", "apply", "boards", "job-boards", "my", "secure", "sso",
  "static", "cdn", "assets", "img", "images", "go", "info", "support", "help",
]);

function pathSegments(url) {
  return url.pathname.split("/").filter(Boolean);
}

function firstSubdomain(host) {
  return host.split(".")[0] || "";
}

/** Classify a URL by host and, when possible, extract an unambiguous key. */
export function classifyUrl(input) {
  let url;
  try {
    url = new URL(input);
  } catch {
    return null;
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") return null;
  const host = url.hostname.toLowerCase();
  const segs = pathSegments(url);

  for (const ats of ATS_ORDER) {
    if (!ATS_HOSTS[ats](host)) continue;
    const key = extractKey(ats, url, host, segs);
    return { ats, board_key: key.key, key_confidence: key.confidence, source: "host" };
  }
  return null;
}

function extractKey(ats, url, host, segs) {
  const sub = firstSubdomain(host);
  const lowerSegs = segs.map((s) => s.toLowerCase());

  switch (ats) {
    case "greenhouse": {
      if (lowerSegs[0] === "embed") {
        const forParam = url.searchParams.get("for") || url.searchParams.get("board");
        if (forParam) return { key: forParam, confidence: "high" };
      }
      const slug = segs[0];
      if (slug && !["embed", "job_board", "boards"].includes(slug.toLowerCase())) {
        return { key: slug, confidence: "high" };
      }
      return { key: null, confidence: "low" };
    }
    case "lever": {
      const slug = segs[0];
      if (slug && !RESERVED_SUBDOMAINS.has(slug.toLowerCase())) {
        return { key: slug, confidence: "high" };
      }
      return { key: null, confidence: "low" };
    }
    case "ashby": {
      const slug = segs[0];
      if (slug && !RESERVED_SUBDOMAINS.has(slug.toLowerCase())) {
        return { key: slug, confidence: "high" };
      }
      return { key: null, confidence: "low" };
    }
    case "workday": {
      // Only a complete tenant|wdN|site triple present in the URL is accepted.
      let m = host.match(/^([a-z0-9-]+)\.(wd\d+)\.myworkdayjobs\.com$/);
      if (m) {
        const site = segs[0];
        if (site) return { key: `${m[1]}|${m[2]}|${site}`, confidence: "high" };
        return { key: null, confidence: "medium" };
      }
      m = host.match(/^(wd\d+)\.myworkdaysite\.com$/);
      if (m && lowerSegs[0] === "recruiting" && segs[1] && segs[2]) {
        return { key: `${segs[1]}|${m[1]}|${segs[2]}`, confidence: "high" };
      }
      return { key: null, confidence: "low" };
    }
    case "icims":
    case "bamboohr":
    case "taleo":
    case "phenom": {
      if (sub && !RESERVED_SUBDOMAINS.has(sub)) return { key: sub, confidence: "high" };
      return { key: null, confidence: "low" };
    }
    case "paylocity": {
      if (sub && !RESERVED_SUBDOMAINS.has(sub)) return { key: sub, confidence: "medium" };
      return { key: null, confidence: "low" };
    }
    case "join": {
      if (lowerSegs[0] === "companies" && segs[1]) {
        return { key: segs[1], confidence: "high" };
      }
      return { key: null, confidence: "low" };
    }
    case "workable": {
      if (sub && !RESERVED_SUBDOMAINS.has(sub)) return { key: sub, confidence: "high" };
      const slug = segs[0];
      if (slug) return { key: slug, confidence: "high" };
      return { key: null, confidence: "low" };
    }
    case "smartrecruiters": {
      if (sub && !RESERVED_SUBDOMAINS.has(sub)) return { key: sub, confidence: "high" };
      const slug = segs[0];
      if (slug) return { key: slug, confidence: "high" };
      return { key: null, confidence: "low" };
    }
    case "jobvite": {
      const slug = segs[0];
      if (slug && !RESERVED_SUBDOMAINS.has(slug.toLowerCase())) {
        return { key: slug, confidence: "high" };
      }
      return { key: null, confidence: "low" };
    }
    default:
      return { key: null, confidence: "low" };
  }
}

/** URLs embedded in the HTML (href/src/action), for ATS link detection. */
export function extractUrls(html, baseUrl, limit = 200) {
  const out = [];
  const re = /(?:href|src|action)\s*=\s*["']([^"']+)["']/gi;
  let m;
  while ((m = re.exec(html)) && out.length < limit) {
    let raw = m[1].trim();
    if (!raw || raw.startsWith("#") || raw.startsWith("javascript:") || raw.startsWith("mailto:")) continue;
    if (raw.startsWith("//")) raw = "https:" + raw;
    try {
      out.push(new URL(raw, baseUrl).href);
    } catch {
      // ignore malformed hrefs
    }
  }
  return out;
}

/** Best ATS evidence from a page body. */
export function detectFromBody(html) {
  if (!html) return null;
  for (const [ats, re] of BODY_MARKERS) {
    if (re.test(html)) return { ats, source: "body" };
  }
  return null;
}

const STRONG_CHALLENGE_MARKERS = [
  /just a moment\.\.\./i,
  /attention required!\s*\|\s*cloudflare/i,
  /checking your browser before accessing/i,
  /enable javascript and cookies to continue/i,
  /verify you are human/i,
  /are you a robot/i,
  /access to this page has been denied/i,
  /pardon our interruption/i,
  /captcha-delivery\.com/i,
  /cf-chl-[a-z0-9]/i,
  /px-captcha/i,
];

const VENDOR_CHALLENGE_MARKERS = [/datadome/i, /perimeterx/i];

export function isChallenge(status, body) {
  if (status === 403 || status === 429) return true;
  if (status >= 500 && body) {
    return (
      STRONG_CHALLENGE_MARKERS.some((re) => re.test(body)) ||
      VENDOR_CHALLENGE_MARKERS.some((re) => re.test(body))
    );
  }
  if (!body) return false;
  // On a 200, only unmistakable bot-wall copy counts. Vendor script names
  // (DataDome, PerimeterX) appear inline on ordinary pages and are too noisy.
  return STRONG_CHALLENGE_MARKERS.some((re) => re.test(body));
}

const CAREERS_PATH = /(^|\/)(careers?|jobs?|join-?us|employment|opportunities|working-here|work-with-us)(\/|$)/i;
const CAREERS_TEXT = /(open positions|job openings|current openings|search jobs|view jobs|join our team|apply now|careers at|job opportunities|open roles|see openings|all jobs)/i;
const NOT_FOUND_TEXT = /(page not found|404 not found|this page (?:does not|could not) be found|no longer available)/i;

export function looksLikeCareersPage(url, status, html) {
  if (status !== 200 || !html) return false;
  // Ignore script payloads: Next.js and friends embed a "Page not found" route
  // component in ordinary pages, which is not visible content.
  const visible = html
    .replace(/<script[\s\S]*?<\/script>/gi, " ")
    .replace(/<style[\s\S]*?<\/style>/gi, " ")
    .slice(0, 300_000);
  if (NOT_FOUND_TEXT.test(visible)) return false;
  const pathHit = CAREERS_PATH.test(new URL(url).pathname);
  const textHit = CAREERS_TEXT.test(visible);
  return pathHit && textHit;
}

/** Does the page plausibly belong to the named employer? */
export function nameEvidence(company, html) {
  if (!html) return false;
  const text = html
    .slice(0, 300_000)
    .replace(/<script[\s\S]*?<\/script>/gi, " ")
    .replace(/<style[\s\S]*?<\/style>/gi, " ")
    .replace(/<[^>]+>/g, " ")
    .toLowerCase();

  const generic = new Set([
    "technologies", "technology", "systems", "group", "corporation", "company",
    "international", "industries", "solutions", "laboratory", "laboratories",
    "semiconductor", "electronics", "communications", "networks", "holdings",
    "global", "research", "scientific", "instruments", "medical", "energy",
  ]);
  const tokens = String(company ?? "")
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, " ")
    .split(/\s+/)
    .filter((t) => t.length >= 4 && !generic.has(t));

  if (tokens.length === 0) {
    const compact = String(company ?? "").toLowerCase().replace(/[^a-z0-9]+/g, "");
    if (compact.length < 3) return false;
    if (compact.length >= 4) {
      return text.replace(/[^a-z0-9]+/g, "").includes(compact);
    }
    // Three-letter names (AMD, RTX) need a word boundary: "amd" inside another
    // word is not evidence.
    return new RegExp(`\\b${compact}\\b`).test(text);
  }
  return tokens.some((t) => text.includes(t));
}

export { ATS_ORDER };
