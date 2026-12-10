import sys, os
from datetime import datetime, timezone, timedelta
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from traffic_watcher import (DAYS, parse_ndw_config, parse_ndw_data, parse_tomtom_route,
                             detect_ferry, build_report, compute_eta_min, compute_normal_min,
                             build_log_row, parse_delays_csv, weekday_stats, weekly_report_text,
                             forecast_text, is_last_weekday_of_month, amsterdam_offset_hours,
                             LOG_HEADER)

AMS = timezone(timedelta(hours=1))
NOW = datetime(2026, 12, 10, 9, 22, tzinfo=AMS)  # Thursday

CONFIG_XML = b"""<?xml version="1.0"?>
<measurementSiteTable>
  <measurementSite id="ABM01_A9_LiafrA22_A9_Velserbroek"><location><value>A9 tussen A22 en Velserbroek</value></location></measurementSite>
  <measurementSite id="ABM01_A9_ReafrA22_A9_Alkmaar"><location><value>A9 tussen A22 en Alkmaar</value></location></measurementSite>
  <measurementSite id="RWS04_NWN_D07_r1_A9_Velsen"><location><value>detector Velsen</value></location></measurementSite>
  <measurementSite id="ABM01_A22_HRL_KnpVelsen"><location><value>A22 richting Velsen</value></location></measurementSite>
</measurementSiteTable>"""

def data_xml(rows):
    items = "".join(
        f'<sitemeasurements><measurementSiteReference ref="{ref}"/>'
        f'<travelTimeData><basicDataReferenceValue><measuredValue><travelTime><duration>{tt}</duration></travelTime></measuredValue></basicDataReferenceValue></travelTimeData>'
        f'</sitemeasurements>' for ref, tt in rows)
    return f'<?xml version="1.0"?><payloadPublication>{items}</payloadPublication>'.encode()


def test_parse_ndw_data_filters_route_segments():
    site_map = parse_ndw_config(CONFIG_XML)
    assert site_map["ABM01_A9_LiafrA22_A9_Velserbroek"]["road"] == "A9"
    segs = parse_ndw_data(data_xml([
        ("ABM01_A9_LiafrA22_A9_Velserbroek", 224),   # on route, keep
        ("ABM01_A9_ReafrA22_A9_Alkmaar", 900),        # wrong direction + Alkmaar, drop
        ("RWS04_NWN_D07_r1_A9_Velsen", 9999),         # point detector, drop
        ("ABM01_A22_HRL_KnpVelsen", 67),              # A22 on route, keep
    ]), site_map)
    ids = [s["segment"] for s in segs]
    assert "ABM01_A9_LiafrA22_A9_Velserbroek" in ids
    assert "ABM01_A22_HRL_KnpVelsen" in ids
    assert len(segs) == 2
    assert segs[0]["live_seconds"] == 224


def tomtom(route_len, tt, delay):
    return {"routes": [{"summary": {"lengthInMeters": route_len, "travelTimeInSeconds": tt, "trafficDelayInSeconds": delay}}]}


def test_detect_ferry():
    now = tomtom(16000, 1500, 300)["routes"][0]["summary"]
    noferry = tomtom(21500, 2280, 300)["routes"][0]["summary"]
    assert detect_ferry(now, noferry) is True
    same = tomtom(21500, 1331, 176)["routes"][0]["summary"]  # same length as detour -> no ferry
    assert detect_ferry(same, noferry) is False


def base_summary(**kw):
    s = {"segments": [], "incidents": [], "planned_works": [], "errors": [],
         "computed_eta_min": 22, "computed_delay_min": 5,
         "tomtom_route_now": None, "tomtom_route_normal": None, "tomtom_route_noferry": None,
         "tomtom_ferry": False, "tomtom_alternatives": [], "tomtom_incidents": []}
    s.update(kw)
    return s


def test_report_normal_day():
    s = base_summary(tomtom_route_now=tomtom(19792, 1331, 400)["routes"][0]["summary"],
                     tomtom_route_normal=tomtom(17980, 1939, 926)["routes"][0]["summary"])
    rep = build_report(s, NOW, "standstill N205 (uncertain)")
    assert "Traffic update: 10-12-'26, Thursday, 09:22" in rep
    assert "Normal travel time: 17 min" in rep
    assert "Current ETA: 22 min" in rep
    assert "Delay: +5 min" in rep
    assert "Confirmed: NDW, TomTom" in rep
    assert "Alternative: none" in rep
    assert "Route: standard" in rep


def test_report_tunnel_closed_ferry_vs_zaandam():
    # simulated: Wijkertunnel closed -> TomTom fastest uses the IJ ferry (short), delay +28
    s = base_summary(
        tomtom_route_now=tomtom(16000, 2700, 1400)["routes"][0]["summary"],      # ferry route, ETA 45
        tomtom_route_normal=tomtom(17980, 1939, 926)["routes"][0]["summary"],     # free-flow 17
        tomtom_route_noferry=tomtom(21500, 2280, 300)["routes"][0]["summary"],    # Zaandam detour, ETA 38
        tomtom_ferry=True,
        computed_eta_min=45, computed_delay_min=28,
        tomtom_incidents=[{"desc": "Wijkertunnel closed", "roads": ["A9"], "delay_s": 1400}])
    rep = build_report(s, NOW, "Wijkertunnel tunnel closed")
    assert "Current ETA: 45 min" in rep
    assert "Delay: +28 min" in rep
    assert "FERRY route ETA 45 min vs ZAANDAM without ferry ETA 38 min" in rep
    assert "take Zaandam" in rep


def test_report_low_delay_no_ferry_warning():
    s = base_summary(tomtom_route_now=tomtom(16000, 1200, 100)["routes"][0]["summary"],
                     tomtom_route_normal=tomtom(17980, 1939, 926)["routes"][0]["summary"],
                     tomtom_route_noferry=tomtom(21500, 2280, 100)["routes"][0]["summary"],
                     tomtom_ferry=True, computed_eta_min=20, computed_delay_min=3)
    rep = build_report(s, NOW, "no delay")
    assert "Delay: +3 min" in rep
    assert "Alternative: none" in rep  # ferry warning only when delay >= +20
    assert "Confirmed: none" in rep


def test_eta_fallback_without_tomtom():
    s = base_summary(computed_eta_min=25, computed_delay_min=8)
    assert compute_eta_min(s) == 25
    assert compute_normal_min(s) == 17
    rep = build_report(s, NOW, "congestion N205")
    assert "Current ETA: 25 min" in rep and "Confirmed: NDW" in rep


# ---------- delay log + stats tests ----------

def test_build_log_row():
    s = base_summary(tomtom_route_now=tomtom(19792, 1331, 400)["routes"][0]["summary"],
                     tomtom_route_normal=tomtom(17980, 1939, 926)["routes"][0]["summary"],
                     rain_mm=2.5)
    row = build_log_row(NOW, s, "congestion A9, Velsen")
    parts = row.split(",")
    assert parts[0] == "2026-12-10"
    assert parts[1] == "Thursday"
    assert parts[3] == "morning"
    assert parts[4] == "22" and parts[5] == "17" and parts[6] == "5"
    assert parts[7] == "congestion A9; Velsen"  # comma sanitized
    assert parts[8] == "2.5"
    assert parts[9] == "0"


def test_is_last_weekday_of_month():
    assert is_last_weekday_of_month(datetime(2026, 12, 31, tzinfo=AMS)) is True   # Thursday
    assert is_last_weekday_of_month(datetime(2026, 12, 10, tzinfo=AMS)) is False


def test_amsterdam_offset_hours():
    # winter -> UTC+1, summer -> UTC+2 (EU DST boundaries 2026: 29 Mar / 25 Oct, 01:00 UTC)
    assert amsterdam_offset_hours(datetime(2026, 12, 10, 12, 0, tzinfo=timezone.utc)) == 1
    assert amsterdam_offset_hours(datetime(2026, 7, 1, 12, 0, tzinfo=timezone.utc)) == 2
    assert amsterdam_offset_hours(datetime(2026, 3, 29, 0, 59, tzinfo=timezone.utc)) == 1
    assert amsterdam_offset_hours(datetime(2026, 3, 29, 1, 0, tzinfo=timezone.utc)) == 2
    assert amsterdam_offset_hours(datetime(2026, 10, 25, 0, 59, tzinfo=timezone.utc)) == 2
    assert amsterdam_offset_hours(datetime(2026, 10, 25, 1, 0, tzinfo=timezone.utc)) == 1


def sample_csv():
    rows = [LOG_HEADER]
    # 3 Thursdays with delays 5, 12, 20 and last one flagged as last-Thursday
    for d, delay, cause, last in [("2026-11-19", "5", "congestion N205", "0"), ("2026-11-26", "12", "congestion A9", "1"), ("2026-12-03", "20", "congestion A9", "0")]:
        dt = datetime.strptime(d, "%Y-%m-%d")
        rows.append(",".join([d, DAYS[dt.weekday()], str(dt.weekday()), "morning", "25", "17", delay, cause, "1.0", last]))
    return "\n".join(rows) + "\n"


def test_parse_and_stats():
    rows = parse_delays_csv(sample_csv())
    assert len(rows) == 3
    stats = weekday_stats(rows)
    thu = stats["Thursday"]
    assert thu["n"] == 3
    assert thu["avg_delay"] == round((5 + 12 + 20) / 3, 1)
    assert thu["max_delay"] == 20
    assert thu["top_cause"] == "congestion A9"


def test_weekly_report_and_forecast():
    rows = parse_delays_csv(sample_csv())
    rep = weekly_report_text(rows, NOW)
    assert "3 rides logged" in rep
    assert "Thursday: 3x" in rep and "+12.3 min" in rep
    monday = datetime(2026, 12, 14, tzinfo=AMS)
    fc = forecast_text(rows, monday, rain_fc=8.0)
    assert "Forecast Monday 14-12-2026" in fc
    assert "no history" in fc
    assert "rain expected (8.0 mm)" in fc
    thu_next = datetime(2026, 12, 31, tzinfo=AMS)  # last Thursday of Dec 2026
    fc2 = forecast_text(rows, thu_next)
    assert "median +12 min" in fc2
    assert "last Thursday of the month" in fc2


if __name__ == "__main__":
    import traceback
    fns = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    failed = 0
    for fn in fns:
        try:
            fn()
            print(f"PASS {fn.__name__}")
        except Exception:
            failed += 1
            print(f"FAIL {fn.__name__}")
            traceback.print_exc()
    print(f"{len(fns) - failed}/{len(fns)} passed")
    raise SystemExit(1 if failed else 0)
