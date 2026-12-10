import asyncio, gzip, io, json, os, re
from datetime import datetime, timedelta, timezone
import xml.etree.ElementTree as ET

from pydantic import BaseModel
import mistralai.workflows as workflows

with workflows.workflow.unsafe.imports_passed_through():
    import httpx
    from mistralai.workflows.client import get_mistral_client

NDW_BASE = "https://opendata.ndw.nu"
FEEDS = {
    "actueel_beeld": f"{NDW_BASE}/actueel_beeld.xml.gz",
    "reistijden_data": f"{NDW_BASE}/reistijden_meetgegevens.xml.gz",
    "reistijden_config": f"{NDW_BASE}/reistijden_configuratie_meetlocaties.xml.gz",
    "werken": f"{NDW_BASE}/planningsfeed_wegwerkzaamheden_en_evenementen.xml.gz",
}
WATCH_ROADS = ("A22", "A9", "N205", "N203")
EXCLUDE_SEG = ("Alkmaar", "Diemen", "Amstel", "Weesp", "Muiden", "afrit", "oprit", "toerit")
ROUTE_TOKENS = ("Velsen", "Haarlem", "Zwanenburg", "Halfweg", "Badhoevedorp", "Schiphol", "N205", "N203", "N200", "Amstelveen", "Ouderkerk", "Zaandam", "N512", "AB4", "BHD", "HRL", "HRR")
ROAD_RE = re.compile(r"^[AENM]\s?\d{1,3}$", re.IGNORECASE)
MODEL = os.environ.get("TRAFFIC_MODEL", "mistral-small-latest")
NTFY_TOPIC = os.environ.get("NTFY_TOPIC", "")
TOMTOM_KEY = os.environ.get("TOMTOM_API_KEY", "")
HOME = "52.4851441,4.6627927"
WORK = "52.3600188,4.7279516"
BBOX = "4.58,52.30,4.82,52.53"  # corridor Beverwijk -> Schiphol area

SYSTEM_PROMPT = """You are Istvan's traffic watcher. Input is a JSON summary of live Dutch road data for the commute Beverwijk -> Schipholweg (home 52.4851441,4.6627927, work 52.3600188,4.7279516):
- tomtom_route_now: TomTom fastest route WITH live traffic (travelTimeInSeconds, trafficDelayInSeconds, lengthInMeters). Current ETA source.
- tomtom_route_noferry: fastest live route AVOIDING FERRIES (via Zaandam/Amsterdam detour).
- tomtom_ferry: true if the recommended route uses a ferry (veerboot over het IJ).
- tomtom_alternatives: TomTom alternative routes (up to 3) with summaries.
- tomtom_route_normal: TomTom fastest route WITHOUT traffic (free-flow). Gives the normal travel time and the usual route length.
- tomtom_incidents: TomTom Traffic API v5 incidents in the corridor (desc, roads, delay_s, magnitude, from).
- segments: NDW live travel time per meetvak on the route (A22, A9 southbound, N205/N203).
- computed_eta_min / computed_delay_min: precomputed from NDW segments (normal = 17 min).
- incidents / planned_works: NDW incidents and roadworks near watched roads.
- now: current local time Europe/Amsterdam "YYYY-MM-DD HH:MM".
- errors: feed errors.

Output EXACTLY this template, nothing else, in this order:
Traffic update: {now_date}, {now_weekday}, {now_time}  (use these fields verbatim for line 1)
Normal travel time: <X> min   (free-flow = round((tomtom_route_normal.travelTimeInSeconds - tomtom_route_normal.trafficDelayInSeconds)/60), fallback 17; traffic=false still includes HISTORICAL traffic, so subtract the delay)
Current ETA: <X> min   (tomtom_route_now.travelTimeInSeconds/60 rounded, fallback computed_eta_min)
Route: <"standaard" if |route_now.length - route_normal.length| < 2000 m else "TomTom raadt ALTERNATIEF aan (langere route om file te vermijden)">
Delay: +<Y> min
Cause of delay: <short Dutch cause or "geen vertraging">
Confirmed: <NDW and/or TomTom, comma separated; NDW counts if computed_delay_min >= 5, TomTom if tomtom_route_now.trafficDelayInSeconds >= 300>
Alternatief: <if tomtom_ferry is true AND Delay >= +20: "VEERBOOT route ETA <route_now min> min vs ZAANDAM zonder veer ETA <route_noferry min> min, kies Zaandam" ; else route alternative or "nvt">
Works: <roadworks on/near route today or "geen">

Rules: use the tomtom_route_now / tomtom_route_normal numbers as described; Delay Y = Current ETA - Normal travel time (can be 0 or negative). Cause must come from confirmed incidents/segments only; mark "onzeker" if inferred. Keep each line short. No greetings, no extra lines."""


def localname(tag):
    return tag.rsplit("}", 1)[-1].lower()


class TrafficInput(BaseModel):
    run_label: str = "morning"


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
            await asyncio.sleep(5 * (i + 1))


@workflows.activity()
async def fetch_and_parse_ndw() -> dict:
    out = {"segments": [], "incidents": [], "planned_works": [], "errors": []}
    async with httpx.AsyncClient(timeout=45, follow_redirects=True) as http:
        # 1) config: measurementSite id -> road/segment
        site_map = {}
        a22_texts = []
        try:
            data = await download(http, FEEDS["reistijden_config"])
            for _, el in ET.iterparse(io.BytesIO(data), events=("end",)):
                if "measurementsite" in localname(el.tag) and "table" not in localname(el.tag):
                    sid = el.attrib.get("id", "")
                    road_m = re.search(r"(?<![A-Za-z])([AEN]\d{1,3})_", sid) or re.search(r"(?<![A-Za-z])([AEN]\d{1,3})$", sid)
                    road = (road_m.group(1) if road_m else "")
                    seg = ""
                    for ch in el.iter():
                        ct = (ch.text or "").strip()
                        if not ct:
                            continue
                        cl = localname(ch.tag)
                        if cl == "value" and road and road in ct and not seg:
                            seg = ct[:120]
                    if sid:
                        site_map[sid] = {"road": road, "segment": seg or sid}
                    if "A22" in (road + seg) or any("A22" in (ch.text or "") for ch in el.iter()) and len(a22_texts) < 40:
                        for ch in el.iter():
                            ct2 = (ch.text or "").strip()
                            if "A22" in ct2 and len(a22_texts) < 40:
                                a22_texts.append(localname(ch.tag) + "=" + ct2[:60])
                    el.clear()
        except Exception as e:
            out["errors"].append(f"config: {e}")

        # 2) data: sitemeasurements -> traveltime per site ref
        refs_seen = []
        try:
            data = await download(http, FEEDS["reistijden_data"])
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
                    refs_seen.append(ref)
                    info = site_map.get(ref, {})
                    road = info.get("road", "")
                    seg_id = info.get("segment", ref)
                    if not seg_id.startswith("ABM"):
                        pass  # skip point detectors; keep real traject sections (ABM01_...)
                    elif road == "A9" and "Re" in seg_id:
                        pass  # other direction, not on the way home
                    elif road != "A22" and ref and any(road.startswith(w) for w in WATCH_ROADS) and not any(e.lower() in seg_id.lower() for e in EXCLUDE_SEG) and any(t.lower() in seg_id.lower() for t in ROUTE_TOKENS):
                        out["segments"].append({"road": road, "segment": seg_id, "live_seconds": min(tt, 1200) if tt else tt})
                    elif road == "A22" and ref and any(t in seg_id for t in ("HRL", "HRR")):
                        out["segments"].append({"road": road, "segment": seg_id, "live_seconds": min(tt, 1200) if tt else tt})
                    el.clear()
        except Exception as e:
            out["errors"].append(f"reistijden: {e}")

        # 3) incidents + works
        for name in ("actueel_beeld", "werken"):
            try:
                data = await download(http, FEEDS[name])
                for _, el in ET.iterparse(io.BytesIO(data), events=("end",)):
                    ln = localname(el.tag)
                    txt = (el.text or "").strip()
                    if txt and ln in ("situationrecord", "incident", "abnormaltraffic", "roadworks", "obstruction"):
                        out["incidents"].append(txt[:200])
                    elif txt and any(w in txt for w in WATCH_ROADS) and ln in ("comment", "description", "worksdescription"):
                        out["planned_works"].append(txt[:200])
                    el.clear()
            except Exception as e:
                out["errors"].append(f"{name}: {e}")

    out["segments"] = out["segments"][:200]
    out["incidents"] = sorted(set(out["incidents"]))[:40]
    out["planned_works"] = sorted(set(out["planned_works"]))[:40]
    roads = [v for v in site_map.values() if v["road"]]
    out["site_map_size"] = len(site_map)
    out["refs_seen"] = len(refs_seen)
    out["ref_samples"] = refs_seen[:5]
    out["refs_in_map"] = sum(1 for r in refs_seen if r in site_map)
    out["road_count"] = len(roads)
    out["road_samples"] = roads[:15]
    ids = list(site_map.keys())
    out["id_samples"] = ids[:20]
    out["a22_texts"] = [t for t in a22_texts][:20]
    return out


@workflows.activity()
async def fetch_tomtom() -> dict:
    out = {"route_now": None, "route_normal": None, "incidents": [], "errors": []}
    if not TOMTOM_KEY:
        out["errors"].append("TOMTOM_API_KEY not set")
        return out
    async with httpx.AsyncClient(timeout=60) as http:
        for tag, traffic, rtype, extra in (("route_now", "true", "fastest", {"maxAlternatives": "3"}),
                                             ("route_normal", "false", "fastest", {}),
                                             ("route_noferry", "true", "fastest", {"avoid": "ferries"})):
            try:
                params = {"key": TOMTOM_KEY, "traffic": traffic, "travelMode": "car",
                          "routeType": rtype, "sectionType": "traffic", "language": "nl-NL", **extra}
                r = await http.get(
                    f"https://api.tomtom.com/routing/1/calculateRoute/{HOME}:{WORK}/json", params=params)
                r.raise_for_status()
                j = r.json()
                rt = (j.get("routes") or [{}])[0]
                out[tag] = rt.get("summary")
                if tag == "route_now":
                    out["alternatives"] = [a.get("summary") for a in j.get("routes", [])[1:4]]
            except Exception as e:
                out["errors"].append(f"tomtom route {tag}: {e}")
        try:
            r = await http.get(
                "https://api.tomtom.com/traffic/services/5/incidentDetails",
                params={"key": TOMTOM_KEY, "bbox": BBOX, "language": "nl-NL",
                        "fields": "{incidents{properties{iconCategory,magnitudeOfDelay,delay,roadNumbers,from,to,events{description,code}}}}"})
            r.raise_for_status()
            j = r.json()
            for inc in j.get("incidents", []):
                p = inc.get("properties", {})
                desc = "; ".join(e.get("description", "") for e in p.get("events", []) if e.get("description"))
                out["incidents"].append({
                    "desc": desc[:200],
                    "roads": p.get("roadNumbers", []),
                    "delay_s": p.get("delay"),
                    "magnitude": p.get("magnitudeOfDelay"),
                    "from": (p.get("from") or "")[:80],
                })
        except Exception as e:
            out["errors"].append(f"tomtom incidents: {e}")
    out["incidents"] = out["incidents"][:30]
    rn, rf = out.get("route_now") or {}, out.get("route_noferry") or {}
    if rn and rf:
        # ferry route over het IJ is much shorter than the Zaandam detour
        out["ferry_in_route"] = rn.get("lengthInMeters", 0) < rf.get("lengthInMeters", 0) - 1500
    return out


@workflows.activity()
async def judge_traffic(summary: dict, run_label: str) -> str:
    client = get_mistral_client()
    d = datetime.now(timezone(timedelta(hours=1)))
    days = ["Monday","Tuesday","Wednesday","Thursday","Friday","Saturday","Sunday"]
    payload = {"run": run_label,
               "now": d.strftime("%Y-%m-%d %H:%M"),
               "now_date": d.strftime("%d-%m-'%y"),
               "now_weekday": days[d.weekday()],
               "now_time": d.strftime("%H:%M"), **summary}
    resp = client.chat.complete(
        model=MODEL,
        messages=[
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": json.dumps(payload, ensure_ascii=False)},
        ],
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
        if input.run_label == "tomtom-debug":
            tt = await fetch_tomtom()
            return json.dumps({"route_now": tt.get("route_now"), "route_normal": tt.get("route_normal"), "route_noferry": tt.get("route_noferry"), "ferry": tt.get("ferry_in_route"), "alternatives": tt.get("alternatives"), "incidents_n": len(tt.get("incidents", [])), "errors": tt.get("errors")}, ensure_ascii=False)[:2500]
        summary = await fetch_and_parse_ndw()
        summary["tomtom_route_now"] = None
        summary["tomtom_route_normal"] = None
        summary["tomtom_incidents"] = []
        tt = await fetch_tomtom()
        summary["tomtom_route_now"] = tt.get("route_now")
        summary["tomtom_route_normal"] = tt.get("route_normal")
        summary["tomtom_route_noferry"] = tt.get("route_noferry")
        summary["tomtom_ferry"] = tt.get("ferry_in_route", False)
        summary["tomtom_alternatives"] = tt.get("alternatives", [])
        summary["tt_debug"] = tt
        summary["tomtom_incidents"] = tt.get("incidents")
        summary["errors"] = summary.get("errors", []) + tt.get("errors", [])
        total_s = sum(x.get("live_seconds") or 0 for x in summary.get("segments", []))
        summary["computed_eta_min"] = round(total_s / 60)
        summary["computed_delay_min"] = round(total_s / 60) - 17
        if input.run_label == "debug":
            segs = summary.get("segments", [])
            by = {}
            for x in segs:
                r = x["road"]; by.setdefault(r, [0, 0]); by[r][0] += 1; by[r][1] += x.get("live_seconds") or 0
            return json.dumps({
                "tomtom_now": summary.get("tomtom_route_now"), "tomtom_normal": summary.get("tomtom_route_normal"), "tomtom_shortest": tt_debug.get("route_shortest"),
                "by_road": by, "eta_min": summary.get("computed_eta_min"),
                "delay_min": summary.get("computed_delay_min"), "n": len(segs),
                "big": [f"{x['road']}:{x['segment']}={x.get('live_seconds')}" for x in segs if (x.get("live_seconds") or 0) > 300],
                "errors": summary.get("errors"),
            }, ensure_ascii=False)[:2500]
        advice = await judge_traffic(summary, input.run_label)
        result = await push_ntfy(advice)
        return f"{advice}\n[{result}]"


async def main():
    await workflows.run_worker([TrafficWatchWorkflow])


if __name__ == "__main__":
    asyncio.run(main())
