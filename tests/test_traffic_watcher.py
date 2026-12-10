import sys, os
from datetime import datetime, timezone, timedelta
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from traffic_watcher import (parse_ndw_config, parse_ndw_data, parse_tomtom_route,
                             detect_ferry, build_report, compute_eta_min, compute_normal_min)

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
    rep = build_report(s, NOW, "stilstaand verkeer N205 (onzeker)")
    assert "Traffic update: 10-12-'26, Thursday, 09:22" in rep
    assert "Normal travel time: 17 min" in rep
    assert "Current ETA: 22 min" in rep
    assert "Delay: +5 min" in rep
    assert "Confirmed: NDW, TomTom" in rep
    assert "Alternatief: nvt" in rep
    assert "Route: standaard" in rep


def test_report_tunnel_closed_ferry_vs_zaandam():
    # simulated: Wijkertunnel closed -> TomTom fastest uses the IJ ferry (short), delay +28
    s = base_summary(
        tomtom_route_now=tomtom(16000, 2700, 1400)["routes"][0]["summary"],      # ferry route, ETA 45
        tomtom_route_normal=tomtom(17980, 1939, 926)["routes"][0]["summary"],     # free-flow 17
        tomtom_route_noferry=tomtom(21500, 2280, 300)["routes"][0]["summary"],    # Zaandam detour, ETA 38
        tomtom_ferry=True,
        computed_eta_min=45, computed_delay_min=28,
        tomtom_incidents=[{"desc": "Wijkertunnel dicht", "roads": ["A9"], "delay_s": 1400}])
    rep = build_report(s, NOW, "tunnel Wijkertunnel dicht")
    assert "Current ETA: 45 min" in rep
    assert "Delay: +28 min" in rep
    assert "VEERBOOT route ETA 45 min vs ZAANDAM zonder veer ETA 38 min" in rep
    assert "kies Zaandam" in rep


def test_report_low_delay_no_ferry_warning():
    s = base_summary(tomtom_route_now=tomtom(16000, 1200, 100)["routes"][0]["summary"],
                     tomtom_route_normal=tomtom(17980, 1939, 926)["routes"][0]["summary"],
                     tomtom_route_noferry=tomtom(21500, 2280, 100)["routes"][0]["summary"],
                     tomtom_ferry=True, computed_eta_min=20, computed_delay_min=3)
    rep = build_report(s, NOW, "geen vertraging")
    assert "Delay: +3 min" in rep
    assert "Alternatief: nvt" in rep  # ferry warning only when delay >= +20
    assert "Confirmed: geen" in rep


def test_eta_fallback_without_tomtom():
    s = base_summary(computed_eta_min=25, computed_delay_min=8)
    assert compute_eta_min(s) == 25
    assert compute_normal_min(s) == 17
    rep = build_report(s, NOW, "file N205")
    assert "Current ETA: 25 min" in rep and "Confirmed: NDW" in rep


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
