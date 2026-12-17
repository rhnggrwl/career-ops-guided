// Domain derivation for careers-URL discovery.
//
// ONE domain per company. We never brute-force hostname permutations: the
// resolver picks the single most likely registrable domain, then the caller
// probes exactly two paths on it (/careers, /jobs).
//
// Sources, cheapest/most reliable first:
//   1. A small hand-curated override map (brand != slug cases).
//   2. coverage/discovery/registry-domains.json, generated offline from the
//      read-only career-ops employer registry (name -> website, and own-domain
//      careers hosts). This is a local knowledge base, not a network probe.
//   3. An ASCII-folded slug + one TLD: <slug>.com, or <slug>.ai when the name
//      ends in "AI". Exactly one guess.

import { readFileSync, existsSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const HERE = dirname(fileURLToPath(import.meta.url));

/** Brand names whose domain is not simply slug.com. Kept deliberately small. */
const OVERRIDES = {
  // Pilot set (hand-checked domain knowledge, no probing).
  "cirrus logic": "cirrus.com",
  "amazon (annapurna labs)": "annapurnalabs.com",
  "ams osram": "ams-osram.com",
  rtx: "rtx.com",
  "virtu financial": "virtufinancial.com",
  "zf friedrichshafen": "zf.com",
  "oxford instruments plasma technology": "oxinst.com",
  "asensus surgical": "asensus.com",
  zipline: "flyzipline.com",
  "savannah river national laboratory": "srnl.doe.gov",
  thinkom: "thinkom.com",
  "commonwealth fusion systems": "cfs.energy",
  "firestorm labs": "firestormlabs.com",
  "adaptive methods": "adaptivemethods.com",
  "lake shore cryotronics": "lakeshore.com",
  vectornav: "vectornav.com",
  "dust photonics": "dustphotonics.com",
  "type one energy": "typeoneenergy.com",
  xreal: "xreal.com",
  "frauscher sensor technology": "frauscher.com",
  "ampere computing": "amperecomputing.com",
  "point2 technology": "point2tech.com",
  litepoint: "litepoint.com",
  "edwards lifesciences": "edwards.com",
  evertz: "evertz.com",
  "blue bird corporation": "blue-bird.com",
  lasertec: "lasertec.co.jp",
  "andor technology": "andor.com",
  "air force research laboratory": "afresearchlab.com",
  intelsat: "intelsat.com",
  "samsung semiconductor": "semiconductor.samsung.com",
  "hewlett packard enterprise": "hpe.com",
  kandou: "kandou.com",
  "moog inc.": "moog.com",
  "parallel wireless": "parallelwireless.com",
  "group14 technologies": "group14technologies.com",
  "heidelberg instruments": "heidelberg-instruments.com",
  "inspire medical systems": "inspiresleep.com",
  "carbon robotics": "carbonrobotics.com",
  "riverside research": "riversideresearch.org",
  teradyne: "teradyne.com",
  "mercury systems": "mrcy.com",
  continental: "continental.com",
  "collins aerospace": "collinsaerospace.com",
  commscope: "commscope.com",
  visteon: "visteon.com",
  "mks instruments": "mksinst.com",
  "samsung electronics": "samsung.com",
  "harvard architecture, circuits and compilers group": "harvard.edu",
  "lumen technologies": "lumen.com",

  // Common universe names where slug.com is wrong or ambiguous.
  nvidia: "nvidia.com",
  amd: "amd.com",
  intel: "intel.com",
  qualcomm: "qualcomm.com",
  apple: "apple.com",
  "texas instruments": "ti.com",
  "stmicroelectronics": "st.com",
  "sk hynix": "skhynix.com",
  "power integrations": "powerint.com",
  skyworks: "skyworksinc.com",
  "skyworks solutions": "skyworksinc.com",
  "alpha and omega semiconductor": "aosmd.com",
  "efficient power conversion (epc)": "epc-co.com",
  "efficient power conversion": "epc-co.com",
  "indie semiconductor": "indiesemi.com",
  "silicon labs": "silabs.com",
  "tower semiconductor": "towersemi.com",
  "x-fab": "xfab.com",
  "skywater technology": "skywatertechnology.com",
  "alphabet": "abc.xyz",
  "google": "google.com",
  meta: "meta.com",
  amazon: "amazon.com",
  microsoft: "microsoft.com",
  "general electric": "ge.com",
  "general motors": "gm.com",
  "lockheed martin": "lockheedmartin.com",
  "northrop grumman": "northropgrumman.com",
  "bae systems": "baesystems.com",
  "l3harris": "l3harris.com",
  "l3harris technologies": "l3harris.com",
  "honeywell": "honeywell.com",
  "raytheon": "rtx.com",
  "raytheon technologies": "rtx.com",
  "pratt & whitney": "pw.utc.com",
  "rolls-royce": "rolls-royce.com",
  "advanced micro devices": "amd.com",
  "marvell": "marvell.com",
  "marvell technology": "marvell.com",
  "micron": "micron.com",
  "micron technology": "micron.com",
  "analog devices": "analog.com",
  "broadcom": "broadcom.com",
  "globalfoundries": "gf.com",
  "onsemi": "onsemi.com",
  "nxp semiconductors": "nxp.com",
  "renesas electronics": "renesas.com",
  "infineon technologies": "infineon.com",
  "microchip technology": "microchip.com",
  "wolfspeed": "wolfspeed.com",
  "qorvo": "qorvo.com",
  "macom": "macom.com",
  "arista networks": "arista.com",
  "alphawave semi": "awavesemi.com",
  "arteris": "arteris.com",
  "synopsys": "synopsys.com",
  "cadence": "cadence.com",
  "siemens eda": "eda.sw.siemens.com",
  "siemens": "siemens.com",
  "sandisk": "sandisk.com",
  "kioxia": "kioxia.com",
  "tsmc": "tsmc.com",
  "vishay intertechnology": "vishay.com",
  "diodes incorporated": "diodes.com",
  "cree": "cree.com",
  "ii-vi": "ii-vi.com",
  "coherent": "coherent.com",
  "lumentum": "lumentum.com",
  "viavi solutions": "viavisolutions.com",
  "keysight technologies": "keysight.com",
  "keysight": "keysight.com",
  "national instruments": "ni.com",
  "ni": "ni.com",
  "tektronix": "tek.com",
  "fluke": "fluke.com",
  "anritsu": "anritsu.com",
  "rohde & schwarz": "rohde-schwarz.com",
  "advantest": "advantest.com",
  "teradyne": "teradyne.com",
  "cohu": "cohu.com",
  "formfactor": "formfactor.com",
  "bruker": "bruker.com",
  "thermo fisher scientific": "thermofisher.com",
  "agilent technologies": "agilent.com",
  "agilent": "agilent.com",
  "zeiss": "zeiss.com",
  "carl zeiss": "zeiss.com",
  "asml": "asml.com",
  "applied materials": "appliedmaterials.com",
  "lam research": "lamresearch.com",
  "kla": "kla.com",
  "kla corporation": "kla.com",
  "tokyo electron": "tel.com",
  "screen": "screen.co.jp",
  "daihen": "daihen.co.jp",
  "disco corporation": "disco.co.jp",
  "disco": "disco.co.jp",
  "ebara": "ebara.com",
  "ulvac": "ulvac.com",
  "entegris": "entegris.com",
  "azenta": "azenta.com",
  "brooks automation": "brooks.com",
  "onto innovation": "ontoinnovation.com",
  "camtek": "camtek.com",
  "nova": "novami.com",
  "pdf solutions": "pdf.com",
  "proteantecs": "proteantecs.com",
  "axcelis": "axcelis.com",
  "veeco": "veeco.com",
  "aixtron": "aixtron.com",
  "mattson technology": "mattson.com",
  "semes": "semes.co.kr",
  "wonik": "wonik.com",
  "samsung sdi": "samsungsdi.com",
  "lg energy solution": "lgenergysolution.com",
  "lg electronics": "lg.com",
  "panasonic": "panasonic.com",
  "sony": "sony.com",
  "canon": "canon.com",
  "nikon": "nikon.com",
  "fujifilm": "fujifilm.com",
  "ricoh": "ricoh.com",
  "seiko epson": "epson.com",
  "epson": "epson.com",
  "hitachi": "hitachi.com",
  "toshiba": "toshiba.com",
  "mitsubishi electric": "mitsubishielectric.com",
  "mitsubishi heavy industries": "mhi.com",
  "kawasaki heavy industries": "khi.co.jp",
  "ihi": "ihi.co.jp",
  "ihi corporation": "ihi.co.jp",
  "sumitomo": "sumitomocorp.com",
  "furukawa electric": "furukawa.co.jp",
  "fujikura": "fujikura.co.jp",
  "yaskawa": "yaskawa.com",
  "fanuc": "fanuc.com",
  "keyence": "keyence.com",
  "omron": "omron.com",
  "murata": "murata.com",
  "tdk": "tdk.com",
  "kyocera": "kyocera.com",
  "ngk": "ngk.co.jp",
  "denso": "denso.com",
  "aist": "aist.go.jp",
  "asml holding": "asml.com",
  "nexperia": "nexperia.com",
  "ams": "ams.com",
  "melexis": "melexis.com",
  "stmicroelectronics n.v.": "st.com",
  "u-blox": "u-blox.com",
  "nordic semiconductor": "nordicsemi.com",
  "dialog semiconductor": "dialog-semiconductor.com",
  "renesas": "renesas.com",
  "cypress semiconductor": "cypress.com",
  "spansion": "spansion.com",
  "atmel": "microchip.com",
  "lattice semiconductor": "latticesemi.com",
  "xilinx": "xilinx.com",
  "altera": "altera.com",
  "microsemi": "microsemi.com",
  "quicklogic": "quicklogic.com",
  "everspin": "everspin.com",
  "rambus": "rambus.com",
  "synaptics": "synaptics.com",
  "semtech": "semtech.com",
  "maxlinear": "maxlinear.com",
  "silicon image": "siliconimage.com",
  "pericom": "pericom.com",
  "diodes": "diodes.com",
  "on semiconductor": "onsemi.com",
  "fairchild semiconductor": "onsemi.com",
  "international rectifier": "infineon.com",
  "freescale": "nxp.com",
  "altera corporation": "altera.com",
  "xilinx inc.": "xilinx.com",
  "lattice": "latticesemi.com",
};

const LEGAL_SUFFIX =
  /(?<![\p{L}\p{N}_-])(inc|llc|ltd|limited|gmbh|co|corp|corporation|sa|s\.a|ag|plc|sl|s\.l|bv|oy|ab|company|group|holdings|technologies|technology|labs|systems|international|industries|solutions|semiconductor|electronics|communications|networks)(?![\p{L}\p{N}_-])/giu;

export function asciiFold(input) {
  return String(input ?? "")
    .normalize("NFKD")
    .replace(/[\u0300-\u036f]/g, "")
    .replace(/[®™©]/g, " ")
    .replace(/&/g, "and");
}

export function normalizeName(name) {
  return String(name ?? "")
    .toLowerCase()
    .replace(/[®™©]/g, " ")
    .replace(LEGAL_SUFFIX, " ")
    .replace(/[.,'’/()|]+/g, " ")
    .replace(/\s+/g, " ")
    .trim();
}

let REGISTRY = null;
function registry() {
  if (REGISTRY) return REGISTRY;
  REGISTRY = new Map();
  const file = join(HERE, "registry-domains.json");
  if (!existsSync(file)) return REGISTRY;
  try {
    const raw = JSON.parse(readFileSync(file, "utf8"));
    // A normalized stem can collide ("Lumen" vs "Lumen Energy" -> "lumen").
    // Only use a normalized key when every registry row agreeing on it also
    // agrees on the domain; otherwise keep exact-name keys only.
    const normalizedDomains = new Map();
    for (const row of raw) {
      if (!row.normalized) continue;
      if (!normalizedDomains.has(row.normalized)) normalizedDomains.set(row.normalized, new Set());
      normalizedDomains.get(row.normalized).add(row.domain);
    }
    for (const row of raw) {
      const keys = [row.name];
      if (row.normalized && normalizedDomains.get(row.normalized)?.size === 1) {
        keys.push(row.normalized);
      }
      for (const k of keys.filter(Boolean)) {
        const key = String(k).toLowerCase();
        if (!REGISTRY.has(key)) REGISTRY.set(key, row.domain);
      }
    }
  } catch {
    // A missing/corrupt index degrades to overrides + slug guesses only.
  }
  return REGISTRY;
}

/**
 * The single most likely domain for a company name.
 * @returns {{domain: string, source: "override"|"registry"|"slug"}}
 */
export function resolveDomain(company) {
  const raw = String(company ?? "").trim();
  const lower = raw.toLowerCase();
  const norm = normalizeName(raw);

  if (OVERRIDES[lower]) return { domain: OVERRIDES[lower], source: "override" };
  if (norm && OVERRIDES[norm]) return { domain: OVERRIDES[norm], source: "override" };

  const reg = registry();
  if (reg.has(lower)) return { domain: reg.get(lower), source: "registry" };
  if (norm && reg.has(norm)) return { domain: reg.get(norm), source: "registry" };

  return { domain: slugGuess(raw), source: "slug" };
}

/** The one automatic fallback domain: ASCII-folded name + one TLD. */
export function slugGuess(company) {
  const raw = String(company ?? "").trim();
  const base = raw.replace(/\([^()]*\)/g, " ").trim() || raw;
  const slug = asciiFold(base)
    .toLowerCase()
    .replace(LEGAL_SUFFIX, " ")
    .replace(/[^a-z0-9]+/g, "")
    .slice(0, 40);
  if (!slug) return "";
  const tld = /(^|\s)ai$/i.test(base.trim()) || /\bai\b/i.test(base) ? ".ai" : ".com";
  return slug + tld;
}

/** eTLD+1 approximation, enough for per-domain scheduling. */
const MULTI_SUFFIX = new Set([
  "co.uk", "org.uk", "ac.uk", "gov.uk", "com.au", "net.au", "org.au", "co.jp",
  "or.jp", "ne.jp", "co.kr", "or.kr", "com.cn", "com.tw", "com.hk", "com.sg",
  "co.in", "co.nz", "co.il", "com.br", "com.mx", "com.tr", "com.sa", "com.ae",
  "co.za", "com.ar", "com.co", "com.my", "com.ph", "com.vn", "co.th", "co.id",
]);

export function registrableDomain(hostname) {
  const host = String(hostname ?? "").toLowerCase().replace(/\.$/, "");
  if (!host || host.includes(":") || /^\d+\.\d+\.\d+\.\d+$/.test(host)) return host;
  const labels = host.split(".").filter(Boolean);
  if (labels.length <= 2) return host;
  const last2 = labels.slice(-2).join(".");
  if (MULTI_SUFFIX.has(last2)) return labels.slice(-3).join(".");
  return last2;
}

/** Hosted site builders where many unrelated employers share one platform. */
const SHARED_PLATFORM_SUFFIXES = [
  "wixsite.com", "squarespace.com", "godaddy.com", "business.site",
  "myshopify.com", "webflow.io", "wordpress.com", "blogspot.com",
  "weebly.com", "site123.me", "jimdo.com", "strikingly.com",
  "carrd.co", "notion.site", "github.io", "herokuapp.com",
];

export function sharedPlatform(hostname) {
  const host = String(hostname ?? "").toLowerCase();
  for (const suffix of SHARED_PLATFORM_SUFFIXES) {
    if (host === suffix || host.endsWith("." + suffix)) return suffix;
  }
  return null;
}
