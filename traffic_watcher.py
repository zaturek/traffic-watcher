import asyncio, base64, gzip, io, json, os, re
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone

try:
    from pydantic import BaseModel
except ImportError:  # plain-python test environments
    class BaseModel:
        def __init__(self, **kw):
            for k, v in kw.items():
                setattr(self, k, v)

try:
    import mistralai.workflows as workflows
    with workflows.workflow.unsafe.imports_passed_through():
        import httpx
        from mistralai.workflows.client import get_mistral_client
    HAS_SDK = True
except ImportError:  # allow plain-python import for unit tests
    HAS_SDK = False
    import contextlib
    class _WorkflowNS:
        class unsafe:
            @staticmethod
            def imports_passed_through():
                return contextlib.nullcontext()
        @staticmethod
        def define(name=None):
            return lambda cls: cls
        @staticmethod
        def entrypoint(fn):
            return fn
        @staticmethod
        def now():
            return datetime.now(timezone.utc)
    class _Workflows:
        workflow = _WorkflowNS()
        @staticmethod
        def activity():
            return lambda fn: fn
    workflows = _Workflows()
    httpx = None

NDW_BASE = "https://opendata.ndw.nu"
FEEDS = {
    "actueel_beeld": f"{NDW_BASE}/actueel_beeld.xml.gz",
    "reistijden_data": f"{NDW_BASE}/reistijden_meetgegevens.xml.gz",
    "reistijden_config": f"{NDW_BASE}/reistijden_configuratie_meetlocaties.xml.gz",
    "werken": f"{NDW_BASE}/planningsfeed_wegwerkzaamheden_en_evenementen.xml.gz",
}
WATCH_ROADS = ("A22", "A9", "N205", "N203")
EXCLUDE_SEG = ("Alkmaar", "Diemen", "Amstel", "Weesp", "Muiden", "afrit", "oprit", "toerit")
ROUTE_TOKENS = ("Velser", "Haarlem", "Zwanenburg", "Halfweg", "Badhoevedorp", "Schiphol", "N205", "N203", "N200", "Amstelveen", "Ouderkerk", "Zaandam", "N512", "AB4", "BHD", "HRL", "HRR")
MODEL = os.environ.get("TRAFFIC_MODEL", "mistral-small-latest")
NTFY_TOPIC = os.environ.get("NTFY_TOPIC", "")
TOMTOM_KEY = os.environ.get("TOMTOM_API_KEY", "")
GITHUB_TOKEN = os.environ.get("GITHUB_TOKEN", "")
GITHUB_REPO = "zaturek/traffic-watcher"
LOG_PATH = "data/delays.csv"
LOG_HEADER = "date,weekday_name,weekday,direction,eta_min,normal_min,delay_min,cause,rain_mm,last_weekday_of_month"
HOME = "52.4851441,4.6627927"
WORK = "52.3600188,4.7279516"
BBOX = "4.58,52.30,4.82,52.53"
DAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]


def _last_sunday(year: int, month: int) -> int:
    d = datetime(year, 12, 31) if month == 12 else datetime(year, month + 1, 1) - timedelta(days=1)
    return d.day - (d.weekday() + 1) % 7


def amsterdam_offset_hours(at_utc: datetime) -> int:
    """EU DST rule: UTC+2 from last Sunday of March 01:00 UTC until last Sunday of October 01:00 UTC, else UTC+1."""
    y = at_utc.year
    start = datetime(y, 3, _last_sunday(y, 3), 1, tzinfo=timezone.utc)
    end = datetime(y, 10, _last_sunday(y, 10), 1, tzinfo=timezone.utc)
    return 2 if start <= at_utc < end else 1


CAUSE_PROMPT = """Given this JSON summary of live Dutch road data for the commute Beverwijk -> Schiphol (home 52.4851441,4.6627927, work 52.3600188,4.7279516):
- tomtom_route_now / tomtom_route_normal / tomtom_route_noferry: TomTom route summaries (travelTimeInSeconds, trafficDelayInSeconds, lengthInMeters)
- tomtom_incidents, tomtom_ferry, tomtom_alternatives
- segments, computed_eta_min, computed_delay_min (NDW)
- incidents, planned_works (NDW)
Return ONLY the cause of the delay as one short Dutch phrase, e.g. "file A9 Velsen", "tunnel Wijkertunnel dicht", "geen vertraging". Use confirmed incidents/segments only; append " (onzeker)" if inferred. No other text."""


def localname(tag):
    return tag.rsplit("}", 1)[-1].lower()


class TrafficInput(BaseModel):
    run_label: str = "morning"


# ---------- pure parsing functions (unit-testable) ----------

def parse_ndw_config(data: bytes) -> dict:
    """measurementSite id -> {road, segment} from the NDW config feed (unzipped XML bytes)."""
    site_map = {}
    for _, el in ET.iterparse(io.BytesIO(data), events=("end",)):
        if "measurementsite" in localname(el.tag) and "table" not in localname(el.tag):
            sid = el.attrib.get("id", "")
            road_m = re.search(r"(?<![A-Za-z])([AEN]\d{1,3})_", sid) or re.search(r"(?<![A-Za-z])([AEN]\d{1,3})$", sid)
            road = road_m.group(1) if road_m else ""
            seg = ""
            for ch in el.iter():
                ct = (ch.text or "").strip()
                if ct and localname(ch.tag) == "value" and road and road in ct and not seg:
                    seg = ct[:120]
            if sid:
                site_map[sid] = {"road": road, "segment": sid, "desc": seg}
            el.clear()
    return site_map


def parse_ndw_data(data: bytes, site_map: dict) -> list:
    """sitemeasurements -> filtered route segments from the NDW live data feed."""
    segments = []
    for _, el in ET.iterparse(io.BytesIO(data), events=("end",)):
        if localname(el.tag) == "sitemeasurements":
            ref, tt = "", None
            for ch in el.iter():
                cl, ct = localname(ch.tag), (ch.text or "").strip()
                if cl == "measurementsitereference":
                    ref = ct or ch.attrib.get("ref") or ch.attrib.get("id") or ch.attrib.get("targetId") or ""
                elif cl in ("traveltime", "duration", "traveltimevalue") and tt is None and ct:
                    try:
                        tt = int(float(ct))
                    except ValueError:
                        pass
            info = site_map.get(ref, {})
            road = info.get("road", "")
            seg_id = info.get("segment", ref)
            if not seg_id.startswith("ABM"):
                pass  # skip point detectors; keep real traject sections (ABM01_...)
            elif road == "A9" and "Re" in seg_id:
                pass  # other direction, not on the way home
            elif road == "A22" and not any(t in seg_id for t in ("HRL", "HRR")):
                pass
            elif ref and any(road.startswith(w) for w in WATCH_ROADS) and not any(e.lower() in seg_id.lower() for e in EXCLUDE_SEG) and any(t.lower() in seg_id.lower() for t in ROUTE_TOKENS):
                segments.append({"road": road, "segment": seg_id, "live_seconds": min(tt, 1200) if tt else tt})
            el.clear()
    return segments


def parse_ndw_text_feed(data: bytes) -> tuple:
    """incidents + planned works from actueel_beeld / werken feeds."""
    incidents, works = [], []
    for _, el in ET.iterparse(io.BytesIO(data), events=("end",)):
        ln = localname(el.tag)
        txt = (el.text or "").strip()
        if txt and ln in ("situationrecord", "incident", "abnormaltraffic", "roadworks", "obstruction"):
            incidents.append(txt[:200])
        elif txt and any(w in txt for w in WATCH_ROADS) and ln in ("comment", "description", "worksdescription"):
            works.append(txt[:200])
        el.clear()
    return sorted(set(incidents))[:40], sorted(set(works))[:40]


def parse_tomtom_route(j: dict, idx: int = 0):
    routes = j.get("routes") or []
    if len(routes) <= idx:
        return None
    return routes[idx].get("summary")


def detect_ferry(route_now: dict, route_noferry: dict) -> bool:
    """Ferry route over het IJ is much shorter than the Zaandam detour."""
    if not route_now or not route_noferry:
        return False
    return route_now.get("lengthInMeters", 0) < route_noferry.get("lengthInMeters", 0) - 1500


# ---------- pure report building (unit-testable) ----------

def compute_eta_min(summary: dict) -> int:
    rn = summary.get("tomtom_route_now") or {}
    if rn.get("travelTimeInSeconds"):
        return round(rn["travelTimeInSeconds"] / 60)
    return summary.get("computed_eta_min") or 0


def compute_normal_min(summary: dict) -> int:
    rnorm = summary.get("tomtom_route_normal") or {}
    if rnorm.get("travelTimeInSeconds"):
        return max(1, round((rnorm["travelTimeInSeconds"] - (rnorm.get("trafficDelayInSeconds") or 0)) / 60))
    return 17


def confirmed_sources(summary: dict) -> list:
    src = []
    if (summary.get("computed_delay_min") or 0) >= 5:
        src.append("NDW")
    rn = summary.get("tomtom_route_now") or {}
    if (rn.get("trafficDelayInSeconds") or 0) >= 300:
        src.append("TomTom")
    return src


def route_label(summary: dict) -> str:
    rn = summary.get("tomtom_route_now") or {}
    rnorm = summary.get("tomtom_route_normal") or {}
    if rn.get("lengthInMeters") and rnorm.get("lengthInMeters") and abs(rn["lengthInMeters"] - rnorm["lengthInMeters"]) >= 2000:
        return "TomTom raadt ALTERNATIEF aan (langere route om file te vermijden)"
    return "standaard"


def alternative_line(summary: dict, delay_min: int) -> str:
    rn = summary.get("tomtom_route_now") or {}
    rf = summary.get("tomtom_route_noferry") or {}
    if summary.get("tomtom_ferry") and delay_min >= 20 and rn.get("travelTimeInSeconds") and rf.get("travelTimeInSeconds"):
        return (f"VEERBOOT route ETA {round(rn['travelTimeInSeconds']/60)} min vs "
                f"ZAANDAM zonder veer ETA {round(rf['travelTimeInSeconds']/60)} min, kies Zaandam")
    return "nvt"


def build_report(summary: dict, now: datetime, cause: str) -> str:
    eta = compute_eta_min(summary)
    normal = compute_normal_min(summary)
    delay = eta - normal
    works = summary.get("planned_works") or []
    lines = [
        "Traffic update: " + now.strftime("%d-%m-") + "'" + now.strftime("%y") + f", {DAYS[now.weekday()]}, {now.strftime('%H:%M')}",
        f"Normal travel time: {normal} min",
        f"Current ETA: {eta} min",
        f"Route: {route_label(summary)}",
        f"Delay: {delay:+d} min",
        f"Cause of delay: {cause}",
        f"Confirmed: {', '.join(confirmed_sources(summary)) or 'geen'}",
        f"Alternatief: {alternative_line(summary, delay)}",
        f"Works: {works[0][:60] if works else 'geen'}",
    ]
    return "\n".join(lines)


# ---------- delay log + stats (unit-testable) ----------

def is_last_weekday_of_month(now: datetime) -> bool:
    return (now + timedelta(days=7)).month != now.month


def build_log_row(now: datetime, summary: dict, cause: str) -> str:
    eta = compute_eta_min(summary)
    normal = compute_normal_min(summary)
    delay = eta - normal
    direction = "morning" if now.hour < 12 else "evening"
    rain = summary.get("rain_mm")
    cause_clean = (cause or "").replace(",", ";").replace("\n", " ")[:60]
    fields = [now.strftime("%Y-%m-%d"), DAYS[now.weekday()], str(now.weekday()), direction,
              str(eta), str(normal), str(delay), cause_clean,
              "" if rain is None else str(rain), "1" if is_last_weekday_of_month(now) else "0"]
    return ",".join(fields)


def parse_delays_csv(text: str) -> list:
    rows = []
    lines = [l for l in (text or "").strip().splitlines() if l.strip()]
    if len(lines) < 2:
        return rows
    header = lines[0].split(",")
    for l in lines[1:]:
        rows.append(dict(zip(header, l.split(","))))
    return rows


def weekday_stats(rows: list) -> dict:
    stats = {}
    for r in rows:
        try:
            d = int(float(r.get("delay_min") or 0))
        except ValueError:
            d = 0
        wd = r.get("weekday_name") or "?"
        s = stats.setdefault(wd, {"n": 0, "delays": [], "causes": {}})
        s["n"] += 1
        s["delays"].append(d)
        c = (r.get("cause") or "").strip()
        if c:
            s["causes"][c] = s["causes"].get(c, 0) + 1
    for wd, s in stats.items():
        ds = sorted(s["delays"])
        s["avg_delay"] = round(sum(ds) / len(ds), 1) if ds else 0
        s["median_delay"] = ds[len(ds) // 2] if ds else 0
        s["max_delay"] = max(ds) if ds else 0
        s["top_cause"] = max(s["causes"], key=s["causes"].get) if s["causes"] else ""
    return stats


def weekly_report_text(rows: list, now: datetime) -> str:
    stats = weekday_stats(rows)
    lines = [f"Weekrapport {now.strftime('%d-%m-%Y')}: {len(rows)} ritten gelogd"]
    for wd in DAYS[:5]:
        s = stats.get(wd)
        if not s:
            continue
        lines.append(f"{wd}: {s['n']}x, gem vertraging +{s['avg_delay']} min (max +{s['max_delay']}), vaakst: {s['top_cause'] or '-'}")
    if not any(stats.get(wd) for wd in DAYS[:5]):
        lines.append("Nog geen data gelogd.")
    return "\n".join(lines)


def forecast_text(rows: list, target: datetime, rain_fc=None) -> str:
    stats = weekday_stats(rows)
    wd = DAYS[target.weekday()]
    s = stats.get(wd)
    if not s:
        base, exp = "geen historie voor deze dag", 0
    else:
        base = f"{s['n']} ritten, mediaan +{s['median_delay']} min, max +{s['max_delay']}"
        exp = s["median_delay"]
    extra = []
    if is_last_weekday_of_month(target):
        extra.append(f"laatste {wd} van de maand")
    if rain_fc is not None and rain_fc >= 5:
        extra.append(f"regen verwacht ({rain_fc} mm)")
    lines = [f"Voorspelling {wd} {target.strftime('%d-%m-%Y')}: 17 min normaal, verwacht ~{17 + exp} min ({base})"]
    if extra:
        lines.append("Let op: " + ", ".join(extra))
    return "\n".join(lines)


# ---------- IO wrappers (activities) ----------

async def download(http, url, tries=2):
    for i in range(tries):
        try:
            r = await http.get(url)
            if r.status_code == 429 and i < tries - 1:
                await asyncio.sleep(3 * (i + 1))
                continue
            r.raise_for_status()
            return gzip.decompress(r.content)
        except Exception:
            if i == tries - 1:
                raise
            await asyncio.sleep(3 * (i + 1))


@workflows.activity()
async def fetch_and_parse_ndw() -> dict:
    out = {"segments": [], "incidents": [], "planned_works": [], "errors": []}
    async with httpx.AsyncClient(timeout=45, follow_redirects=True) as http:
        async def get(name):
            try:
                return name, await download(http, FEEDS[name])
            except Exception as e:
                out["errors"].append(f"{name}: {e}")
                return name, None
        results = dict(await asyncio.gather(*[get(n) for n in FEEDS]))
        site_map = parse_ndw_config(results["reistijden_config"]) if results.get("reistijden_config") else {}
        if results.get("reistijden_data"):
            out["segments"] = parse_ndw_data(results["reistijden_data"], site_map)[:200]
        for name in ("actueel_beeld", "werken"):
            if results.get(name):
                inc, works = parse_ndw_text_feed(results[name])
                out["incidents"] += inc
                out["planned_works"] += works
    return out


@workflows.activity()
async def fetch_tomtom() -> dict:
    out = {"route_now": None, "route_normal": None, "route_noferry": None, "ferry_in_route": False, "alternatives": [], "incidents": [], "errors": []}
    if not TOMTOM_KEY:
        out["errors"].append("TOMTOM_API_KEY not set")
        return out
    async with httpx.AsyncClient(timeout=60) as http:
        for tag, traffic, extra in (("route_now", "true", {"maxAlternatives": "3"}),
                                     ("route_normal", "false", {}),
                                     ("route_noferry", "true", {"avoid": "ferries"})):
            try:
                r = await http.get(
                    f"https://api.tomtom.com/routing/1/calculateRoute/{HOME}:{WORK}/json",
                    params={"key": TOMTOM_KEY, "traffic": traffic, "travelMode": "car",
                            "routeType": "fastest", "sectionType": "traffic", "language": "nl-NL", **extra})
                r.raise_for_status()
                j = r.json()
                out[tag] = parse_tomtom_route(j, 0)
                if tag == "route_now":
                    out["alternatives"] = [parse_tomtom_route(j, i) for i in range(1, 4)]
            except Exception as e:
                out["errors"].append(f"tomtom route {tag}: {e}")
        out["ferry_in_route"] = detect_ferry(out.get("route_now"), out.get("route_noferry"))
        try:
            r = await http.get(
                "https://api.tomtom.com/traffic/services/5/incidentDetails",
                params={"key": TOMTOM_KEY, "bbox": BBOX, "language": "nl-NL",
                        "fields": "{incidents{properties{iconCategory,magnitudeOfDelay,delay,roadNumbers,from,to,events{description,code}}}}"})
            r.raise_for_status()
            for inc in r.json().get("incidents", []):
                p = inc.get("properties", {})
                desc = "; ".join(e.get("description", "") for e in p.get("events", []) if e.get("description"))
                out["incidents"].append({"desc": desc[:200], "roads": p.get("roadNumbers", []),
                                         "delay_s": p.get("delay"), "magnitude": p.get("magnitudeOfDelay"),
                                         "from": (p.get("from") or "")[:80]})
        except Exception as e:
            out["errors"].append(f"tomtom incidents: {e}")
    out["incidents"] = out["incidents"][:30]
    return out


@workflows.activity()
async def fetch_rain() -> dict:
    """Open-Meteo (no key): precipitation today + tomorrow for home."""
    try:
        async with httpx.AsyncClient(timeout=30) as http:
            r = await http.get("https://api.open-meteo.com/v1/forecast",
                               params={"latitude": 52.4851, "longitude": 4.6628,
                                       "daily": "precipitation_sum", "forecast_days": 2,
                                       "timezone": "Europe/Amsterdam"})
            r.raise_for_status()
            j = r.json()
            daily = j.get("daily", {})
            today = datetime.now(timezone(timedelta(hours=1))).strftime("%Y-%m-%d")
            rain_today = rain_tom = None
            for d, v in zip(daily.get("time") or [], daily.get("precipitation_sum") or []):
                if d == today:
                    rain_today = v
                elif rain_tom is None:
                    rain_tom = v
            return {"rain_today_mm": rain_today, "rain_tomorrow_mm": rain_tom}
    except Exception as e:
        return {"error": str(e)}


@workflows.activity()
async def read_delay_log() -> str:
    if not GITHUB_TOKEN:
        return LOG_HEADER + "\n"
    async with httpx.AsyncClient(timeout=30) as http:
        r = await http.get(f"https://api.github.com/repos/{GITHUB_REPO}/contents/{LOG_PATH}",
                           headers={"Authorization": f"Bearer {GITHUB_TOKEN}",
                                    "Accept": "application/vnd.github+json"})
        if r.status_code == 404:
            return LOG_HEADER + "\n"
        r.raise_for_status()
        return base64.b64decode(r.json()["content"]).decode()


@workflows.activity()
async def append_delay_log(row: str) -> str:
    if not GITHUB_TOKEN:
        return "GITHUB_TOKEN not set; not logged"
    async with httpx.AsyncClient(timeout=30) as http:
        h = {"Authorization": f"Bearer {GITHUB_TOKEN}", "Accept": "application/vnd.github+json"}
        r = await http.get(f"https://api.github.com/repos/{GITHUB_REPO}/contents/{LOG_PATH}", headers=h)
        if r.status_code == 404:
            content, sha = LOG_HEADER + "\n", None
        else:
            r.raise_for_status()
            j = r.json()
            content, sha = base64.b64decode(j["content"]).decode(), j["sha"]
        new_content = content.rstrip("\n") + "\n" + row + "\n"
        payload = {"message": "log traffic run", "content": base64.b64encode(new_content.encode()).decode()}
        if sha:
            payload["sha"] = sha
        r = await http.put(f"https://api.github.com/repos/{GITHUB_REPO}/contents/{LOG_PATH}", headers=h, json=payload)
        r.raise_for_status()
        return "logged"


@workflows.activity()
async def judge_traffic(summary: dict, run_label: str) -> str:
    client = get_mistral_client()
    payload = {"run": run_label, **summary}
    resp = client.chat.complete(
        model=MODEL,
        messages=[{"role": "system", "content": CAUSE_PROMPT},
                  {"role": "user", "content": json.dumps(payload, ensure_ascii=False)}],
        temperature=0.2,
    )
    return resp.choices[0].message.content.strip()


@workflows.activity()
async def push_ntfy(message: str) -> str:
    if not NTFY_TOPIC:
        return "NTFY_TOPIC not set; logged only"
    async with httpx.AsyncClient(timeout=30) as http:
        r = await http.post(f"https://ntfy.sh/{NTFY_TOPIC}", content=message.encode(),
                            headers={"Title": "Verkeer watcher", "Priority": "4"})
        r.raise_for_status()
    return "pushed"


@workflows.workflow.define(name="traffic-watch")
class TrafficWatchWorkflow:
    @workflows.workflow.entrypoint
    async def run(self, input: TrafficInput) -> str:
        # workflow code must be deterministic: use workflow.now(), never datetime.now()
        now_utc = workflows.workflow.now()
        now = now_utc.astimezone(timezone(timedelta(hours=amsterdam_offset_hours(now_utc))))
        if input.run_label == "tomtom-debug":
            tt = await fetch_tomtom()
            return json.dumps(tt, ensure_ascii=False, default=str)[:2500]
        if input.run_label == "weekly-report":
            rows = parse_delays_csv(await read_delay_log())
            report = weekly_report_text(rows, now)
            res = await push_ntfy(report)
            return f"{report}\n[{res}]"
        if input.run_label == "forecast":
            target = now + timedelta(days=1)
            rain = await fetch_rain()
            rows = parse_delays_csv(await read_delay_log())
            report = forecast_text(rows, target, rain.get("rain_tomorrow_mm"))
            res = await push_ntfy(report)
            return f"{report}\n[{res}]"
        summary = await fetch_and_parse_ndw()
        tt = await fetch_tomtom()
        summary["tomtom_route_now"] = tt.get("route_now")
        summary["tomtom_route_normal"] = tt.get("route_normal")
        summary["tomtom_route_noferry"] = tt.get("route_noferry")
        summary["tomtom_ferry"] = tt.get("ferry_in_route", False)
        summary["tomtom_alternatives"] = tt.get("alternatives", [])
        summary["tomtom_incidents"] = tt.get("incidents", [])
        summary["errors"] = summary.get("errors", []) + tt.get("errors", [])
        total_s = sum(x.get("live_seconds") or 0 for x in summary.get("segments", []))
        summary["computed_eta_min"] = round(total_s / 60)
        summary["computed_delay_min"] = round(total_s / 60) - 17
        if input.run_label == "debug":
            return json.dumps(summary, ensure_ascii=False, default=str)[:2500]
        rain = await fetch_rain()
        summary["rain_mm"] = rain.get("rain_today_mm")
        cause = await judge_traffic(summary, input.run_label)
        report = build_report(summary, now, cause)
        result = await push_ntfy(report)
        log_row = build_log_row(now, summary, cause)
        log_res = await append_delay_log(log_row)
        return f"{report}\n[{result}; {log_res}]"


async def main():
    await workflows.run_worker([TrafficWatchWorkflow])


if __name__ == "__main__":
    asyncio.run(main())
