import importlib.util, os, sys
from datetime import datetime

spec = importlib.util.spec_from_file_location("tw", os.path.join(os.path.dirname(__file__), "..", "traffic_watcher.py"))
tw = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tw)

fails = []
def check(name, cond):
    print(("PASS" if cond else "FAIL"), name)
    if not cond:
        fails.append(name)

# --- NDW config parsing ---
cfg = b"""<?xml version="1.0"?><measurementSiteTable><measurementSite id="ABM01_A9_2.5_Velserbroek_Velsen"><values><value>A9 Velsen</value></values></measurementSite>
<measurementSite id="ABM01_A9_7.0_Alkmaar_Alkmaar"><values><value>A9 Alkmaar</value></values></measurementSite>
<measurementSite id="RWS01_MST_N205_Halfweg"><values><value>N205 Halfweg</value></values></measurementSite>
<measurementSite id="ABM01_A22_12.3_HRL_Haarlem"><values><value>A22 Haarlem</value></values></measurementSite></measurementSiteTable>"""
sm = tw.parse_ndw_config(cfg)
check("config: 4 sites", len(sm) == 4)
check("config: road extracted", sm["ABM01_A9_2.5_Velserbroek_Velsen"]["road"] == "A9")

# --- NDW data parsing / filtering ---
data = b"""<?xml version="1.0"?><ns:feed xmlns:ns="x"><ns:situationPublication><ns:situation><ns:situationRecord xsi:type="ns:GroupOfMeasurements" id="s1">
<ns:measurementSiteReference ref="ABM01_A9_2.5_Velserbroek_Velsen"/>
<ns:measuredValue><ns:measuredValue><ns:basicDataValue xsi:type="ns:TravelTimeData"><ns:travelTime>180</ns:travelTime></ns:basicDataValue></ns:measuredValue></ns:measuredValue>
</ns:situationRecord>
<ns:situationRecord xsi:type="ns:GroupOfMeasurements" id="s2">
<ns:measurementSiteReference ref="ABM01_A9_7.0_Alkmaar_Alkmaar"/>
<ns:measuredValue><ns:measuredValue><ns:basicDataValue xsi:type="ns:TravelTimeData"><ns:travelTime>60</ns:travelTime></ns:basicDataValue></ns:measuredValue></ns:measuredValue>
ns:situationRecord>
<ns:situationRecord xsi:type="ns:GroupOfMeasurements" id="s3">
<ns:measurementSiteReference ref="RWS01_MST_N205_Halfweg"/>
<ns:measuredValue><ns:measuredValue><ns:basicDataValue xsi:type="ns:TravelTimeData"><ns:travelTime>90</ns:travelTime></ns:basicDataValue></ns:measuredValue></ns:measuredValue>
</ns:situationRecord>
<ns:situationRecord xsi:type="ns:GroupOfMeasurements" id="s4">
<ns:measurementSiteReference ref="ABM01_A22_12.3_HRL_Haarlem"/>
<ns:measuredValue><ns:measuredValue><ns:basicDataValue xsi:type="ns:TravelTimeData"><ns:duration>120</ns:duration></ns:basicDataValue></ns:measuredValue></ns:measuredValue>
</ns:situationRecord></ns:situationPublication></ns:feed>"""
segs = tw.parse_ndw_data(data, sm)
ids = [s["segment"] for s in segs]
check("data: Velser kept", "ABM01_A9_2.5_Velserbroek_Velsen" in ids)
check("data: Alkmaar excluded", "ABM01_A9_7.0_Alkmaar_Alkmaar" not in ids)
check("data: RWS point detector excluded", "RWS01_MST_N205_Halfweg" not in ids)
check("data: A22 kept", "ABM01_A22_12.3_HRL_Haarlem" in ids)
check("data: duration parsed", any(s.get("live_seconds") == 120 for s in segs))

# --- ferry detection ---
check("ferry: yes", tw.detect_ferry({"lengthInMeters": 18000}, {"lengthInMeters": 24000}) is True)
check("ferry: no (close)", tw.detect_ferry({"lengthInMeters": 23500}, {"lengthInMeters": 24000}) is False)
check("ferry: missing", tw.detect_ferry(None, {"lengthInMeters": 1}) is False)

# --- report building (simulated tunnel closure) ---
now = datetime(2026, 12, 10, 16, 15)
summary = {
    "tomtom_route_now": {"travelTimeInSeconds": 35 * 60, "trafficDelayInSeconds": 18 * 60, "lengthInMeters": 18000},
    "tomtom_route_normal": {"travelTimeInSeconds": 25 * 60, "trafficDelayInSeconds": 8 * 60, "lengthInMeters": 23000},
    "tomtom_route_noferry": {"travelTimeInSeconds": 42 * 60, "lengthInMeters": 24000},
    "tomtom_ferry": True,
    "computed_eta_min": 35, "computed_delay_min": 18,
    "segments": [], "planned_works": [],
}
rep = tw.build_report(summary, now, "tunnel Wijkertunnel dicht")
check("report: header", rep.splitlines()[0].startswith("Traffic update: 10-12-'26, Thursday, 16:15"))
check("report: normal = 25-8 = 17", "Normal travel time: 17 min" in rep)
check("report: ETA 35", "Current ETA: 35 min" in rep)
check("report: delay +18", "Delay: +18 min" in rep)
check("report: ferry-vs-Zaandam line", "ZAANDAM zonder veer ETA 42 min" in rep and "VEERBOOT route ETA 35 min" in rep)
check("report: confirmed", "Confirmed: NDW, TomTom" in rep)

# --- log row ---
row = tw.build_log_row(now, summary, "tunnel Wijkertunnel dicht, file")
check("log: csv fields", row.startswith("2026-12-10,Thursday,3,evening,35,17,18,tunnel Wijkertunnel dicht; file"))
check("log: last weekday flag 0", row.endswith(",0"))
row2 = tw.build_log_row(datetime(2026, 12, 25, 16, 0), summary, "x")
check("log: last weekday flag 1 (25 dec + 7 = jan)", row2.endswith(",1"))

# --- csv stats / weekly report / forecast ---
csv_text = tw.LOG_HEADER + "\n" + "\n".join([
    "2026-12-07,Monday,0,evening,25,17,8,file A9,0.0,0",
    "2026-12-08,Tuesday,1,evening,30,17,13,file A9,2.0,0",
    "2026-12-09,Wednesday,2,evening,35,17,18,tunnel dicht,5.0,0",
    "2026-12-10,Thursday,3,evening,22,17,5,file,0.0,0",
])
rows = tw.parse_delays_csv(csv_text)
check("csv: 4 rows", len(rows) == 4)
stats = tw.weekday_stats(rows)
check("stats: Wednesday avg 18", stats["Wednesday"]["avg_delay"] == 18)
check("stats: Tuesday top cause", stats["Tuesday"]["top_cause"] == "file A9")
wr = tw.weekly_report_text(rows, now)
check("weekly: header", wr.startswith("Weekrapport 10-12-2026: 4 ritten gelogd"))
check("weekly: Wednesday line", "Wednesday: 1x, gem vertraging +18 min" in wr)
fc = tw.forecast_text(rows, datetime(2026, 12, 11), rain_fc=8.0)
check("forecast: Thursday line", fc.startswith("Voorspelling Thursday 11-12-2026"))
check("forecast: rain note", "regen verwacht (8.0 mm)" in fc)

print()
print(f"{len(fails)} failures" if fails else "ALL TESTS PASSED")
sys.exit(1 if fails else 0)
