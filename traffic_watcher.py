import asyncio, gzip, io, json, os, re
import xml.etree.ElementTree as ET

from pydantic import BaseModel
import mistralai.workflows as workflows

with workflows.workflow.unsafe.imports_passed_through():
    import httpx
    from mistralai.workflows.client import get_mistral_client

NDW_BASE = "https://opendata.ndw.nu"
FEEDS = {
    "actueel_beeld": f"{NDW_BASE}/actueel_beeld.xml.gz",
    "reistijden": f"{NDW_BASE}/traveltime.xml.gz",
    "werken": f"{NDW_BASE}/planningsfeed_wegwerkzaamheden_en_evenementen.xml.gz",
}
WATCH_ROADS = ("A22", "A9", "N205", "N203")
ROAD_RE = re.compile(r"^[AENM]\d{1,3}$", re.IGNORECASE)
MODEL = os.environ.get("TRAFFIC_MODEL", "mistral-small-latest")
NTFY_TOPIC = os.environ.get("NTFY_TOPIC", "")

SYSTEM_PROMPT = """You are Istvan's traffic watcher. You receive a JSON summary of live Dutch road data:
- segments: live travel time per road segment on Istvan's commute (Hendrik Mandeweg, Beverwijk -> Schipholweg, Boesingheliede): road, segment, live_seconds, on A22/A9/N205 plus ring N203/A9 Haarlem/IJmuiden
- incidents: current incidents/closures (incl. tunnels)
- planned_works: roadworks/events planned in coming 7 days near these roads
- errors: any feed errors
- route: main route 17.5 km, free-flow ~17 min
Tasks: 1) ETA = sum of live segment times vs free-flow. 2) List confirmed causes (closures, incidents, jams, works, rain). 3) If no cause found but this weekday/time is historically bad, say so; never invent causes; mark CONFIRMED vs PATTERN. 4) Output in Dutch, max 4 lines: "Vertrek: HH:MM | ETA: X min (normaal Y) | [oorzaak] | betrouwbaarheid: hoog/middel" plus one action line if needed (e.g. tunnel dicht -> alternative). Short, factual, no greetings."""


def localname(tag):
    return tag.rsplit("}", 1)[-1].lower()


class TrafficInput(BaseModel):
    run_label: str = "morning"


@workflows.activity()
async def fetch_and_parse_ndw() -> dict:
    out = {"segments": [], "incidents": [], "planned_works": [], "errors": []}
    async with httpx.AsyncClient(timeout=180, follow_redirects=True) as http:
        for name, url in FEEDS.items():
            try:
                r = await http.get(url)
                r.raise_for_status()
                data = gzip.decompress(r.content)
            except Exception as e:
                out["errors"].append(f"{name} download: {e}")
                continue
            try:
                for _, el in ET.iterparse(io.BytesIO(data), events=("end",)):
                    ln = localname(el.tag)
                    if name == "reistijden":
                        diag = out.setdefault("diag", {"tags": {}, "roadlike": []})
                        diag["tags"][ln] = diag["tags"].get(ln, 0) + 1
                        t2 = (el.text or "").strip()
                        if t2 and re.match(r"^[AENM]\\s?\\d{1,3}$", t2, re.IGNORECASE) and len(diag["roadlike"]) < 30:
                            diag["roadlike"].append(t2)
                    if name == "reistijden" and "measurementsite" in ln:
                        rec = {}
                        for ch in el.iter():
                            cl, ct = localname(ch.tag), (ch.text or "").strip()
                            if not ct:
                                continue
                            if ROAD_RE.match(ct):
                                rec.setdefault("road", ct.upper())
                            elif cl in ("traveltime", "traveltimevalue"):
                                try:
                                    rec["live_seconds"] = int(float(ct))
                                except ValueError:
                                    pass
                            elif cl in ("location", "sitename", "description", "roadname"):
                                rec.setdefault("segment", ct[:120])
                        road = rec.get("road", "")
                        if any(road.startswith(w) for w in WATCH_ROADS):
                            rec.setdefault("segment", road)
                            out["segments"].append(rec)
                    elif name != "reistijden":
                        txt = (el.text or "").strip()
                        if txt and ln in ("situationrecord", "incident", "abnormaltraffic", "roadworks", "obstruction"):
                            out["incidents"].append(txt[:200])
                        elif txt and any(w in txt for w in WATCH_ROADS) and ln in ("comment", "description", "worksdescription"):
                            out["planned_works"].append(txt[:200])
                    el.clear()
            except Exception as e:
                out["errors"].append(f"{name} parse: {e}")
    out["segments"] = out["segments"][:200]
    out["incidents"] = sorted(set(out["incidents"]))[:40]
    out["planned_works"] = sorted(set(out["planned_works"]))[:40]
    return out


@workflows.activity()
async def judge_traffic(summary: dict, run_label: str) -> str:
    client = get_mistral_client()
    payload = {"run": run_label, **summary}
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
        summary = await fetch_and_parse_ndw()
        if input.run_label == "debug":
            return json.dumps(summary, ensure_ascii=False)[:3000]
        advice = await judge_traffic(summary, input.run_label)
        result = await push_ntfy(advice)
        return f"{advice}\n[{result}]"


async def main():
    await workflows.run_worker([TrafficWatchWorkflow])


if __name__ == "__main__":
    asyncio.run(main())
