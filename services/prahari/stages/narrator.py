"""narrator: writes each incident's three-line story in English, Hindi and Kannada and sends
the driver a nudge in their own language when the playbook calls for one.

Deterministic templates filled from the facts the fusion engine computed: no model calls, no
cost, no hallucinated numbers. Every figure in a narrative is a figure in the evidence.
Also stamps end-to-end latency (first lineage stamp -> now) on the incident.
"""
from __future__ import annotations


from ..bus import Record
from ..runtime import Out, Stage


def _n(x, nd=1):
    if x is None:
        return "?"
    x = float(x)
    return f"{x:.{nd}f}".rstrip("0").rstrip(".") if nd else f"{x:.0f}"


def fuel_theft(f: dict) -> dict:
    L, dwell, label, place = _n(f["litres"]), f["dwell_min"], f["label"], f["place"]
    if f.get("moving"):
        return {
            "en": f"{label}'s fuel reading remained {L} L lower after filtering and accounting for expected consumption near {place}. Check for a leak or a siphon hose.",
            "hi": f"{place} के पास फ़िल्टर और अनुमानित खपत के बाद {label} का ईंधन स्तर {L} लीटर कम रहा। रिसाव या साइफ़न पाइप जाँचें।",
            "kn": f"{place} ಬಳಿ ಫಿಲ್ಟರ್ ಮತ್ತು ಅಂದಾಜು ಬಳಕೆಯನ್ನು ಲೆಕ್ಕಿಸಿದ ಬಳಿಕ {label} ನ ಇಂಧನ ಮಟ್ಟ {L} ಲೀಟರ್ ಕಡಿಮೆಯಿತ್ತು. ಸೋರಿಕೆ ಅಥವಾ ಸೈಫನ್ ಪೈಪ್ ಪರಿಶೀಲಿಸಿ.",
        }
    eng = " with the engine off" if f.get("ign_off") else ""
    eng_hi = " इंजन बंद करके" if f.get("ign_off") else ""
    eng_kn = " ಎಂಜಿನ್ ಆಫ್ ಮಾಡಿ" if f.get("ign_off") else ""
    tam = " The tracker's main power was cut during the stop." if f.get("tamper") else ""
    tam_hi = " रुकने के दौरान ट्रैकर की मुख्य बिजली काटी गई।" if f.get("tamper") else ""
    tam_kn = " ನಿಲುಗಡೆ ವೇಳೆ ಟ್ರ್ಯಾಕರ್‌ನ ಮುಖ್ಯ ವಿದ್ಯುತ್ ಕಡಿತಗೊಳಿಸಲಾಗಿದೆ." if f.get("tamper") else ""
    return {
        "en": f"{label} stopped {dwell} min at {place}{eng}. Fuel fell {L} L and no fuel-card transaction covers it.{tam}",
        "hi": f"{label} {place} पर{eng_hi} {dwell} मिनट रुका। ईंधन {L} लीटर घटा और कोई फ्यूल-कार्ड लेनदेन नहीं मिला।{tam_hi}",
        "kn": f"{label} {place} ಬಳಿ{eng_kn} {dwell} ನಿಮಿಷ ನಿಂತಿತ್ತು. ಇಂಧನ {L} ಲೀಟರ್ ಕಡಿಮೆಯಾಗಿದೆ, ಯಾವುದೇ ಫ್ಯೂಯಲ್ ಕಾರ್ಡ್ ವಹಿವಾಟು ಇಲ್ಲ.{tam_kn}",
    }


def micro_siphon(f: dict) -> dict:
    total, n, h, label = _n(f["total"]), f["n"], _n(max(f["hours"], 0.1)), f["label"]
    return {
        "en": f"The stop ledger estimates {total} L of unexplained fuel loss for {label} across {n} stops in {h} h. Review the readings at each stop.",
        "hi": f"{label} के {h} घंटों में {n} पड़ावों पर अनुमानित {total} लीटर ईंधन की कमी दर्ज हुई। हर पड़ाव की रीडिंग देखें।",
        "kn": f"{label} ನ {h} ಗಂಟೆಗಳಲ್ಲಿ {n} ನಿಲುಗಡೆಗಳಲ್ಲಿ ಅಂದಾಜು {total} ಲೀಟರ್ ಇಂಧನ ನಷ್ಟ ದಾಖಲಾಗಿದೆ. ಪ್ರತಿ ನಿಲುಗಡೆಯ ಇಂಧನ ಮಾಪನವನ್ನು ಪರಿಶೀಲಿಸಿ.",
    }


def short_fill(f: dict) -> dict:
    card, sensor, diff, pump = f["card"], f["sensor"], f["diff"], f.get("pump") or f["place"]
    if f.get("phantom"):
        return {
            "en": f"Fuel card billed {card} L at {pump}, but no refuel reached the tank of {f['label']}.",
            "hi": f"{pump} पर फ्यूल कार्ड से {card} लीटर का बिल बना, पर {f['label']} के टैंक में कोई ईंधन नहीं पहुँचा।",
            "kn": f"{pump} ನಲ್ಲಿ ಫ್ಯೂಯಲ್ ಕಾರ್ಡ್‌ನಲ್ಲಿ {card} ಲೀಟರ್ ಬಿಲ್ ಆಗಿದೆ, ಆದರೆ {f['label']} ಟ್ಯಾಂಕ್‌ಗೆ ಇಂಧನ ಬಂದಿಲ್ಲ.",
        }
    return {
        "en": f"Fuel card billed {card} L at {pump}, but the tank received {sensor} L: {diff} L short.",
        "hi": f"{pump} पर फ्यूल कार्ड से {card} लीटर का बिल बना, पर टैंक में केवल {sensor} लीटर पहुँचा। {diff} लीटर कम।",
        "kn": f"{pump} ನಲ್ಲಿ ಫ್ಯೂಯಲ್ ಕಾರ್ಡ್‌ನಲ್ಲಿ {card} ಲೀಟರ್ ಬಿಲ್ ಆಗಿದೆ, ಆದರೆ ಟ್ಯಾಂಕ್‌ಗೆ {sensor} ಲೀಟರ್ ಮಾತ್ರ ಬಂದಿದೆ. {diff} ಲೀಟರ್ ಕಡಿಮೆ.",
    }


def cargo_tamper(f: dict) -> dict:
    km, dwell, t, label, place = _n(f["km"]), f["dwell_min"], _n(f["t"]), f["label"], f["place"]
    door = " and the rear door opened" if f.get("door") else ""
    door_hi = " और पिछला दरवाज़ा खुला" if f.get("door") else ""
    door_kn = ", ಹಿಂಬದಿ ಬಾಗಿಲು ತೆರೆದಿದೆ" if f.get("door") else ""
    return {
        "en": f"{label} left its planned route by {km} km and stopped {dwell} min near {place}, outside any customer site. Axle load fell {t} t{door}.",
        "hi": f"{label} तय रास्ते से {km} किमी हटकर {place} के पास {dwell} मिनट रुका। एक्सल लोड {t} टन घटा{door_hi}।",
        "kn": f"{label} ನಿಗದಿತ ಮಾರ್ಗದಿಂದ {km} ಕಿ.ಮೀ. ಬೇರೆಡೆಗೆ ಹೋಗಿ {place} ಬಳಿ {dwell} ನಿಮಿಷ ನಿಂತಿತ್ತು. ಆಕ್ಸಲ್ ಲೋಡ್ {t} ಟನ್ ಕಡಿಮೆಯಾಗಿದೆ{door_kn}.",
    }


def fatigue(f: dict) -> dict:
    name, h, m, place = f.get("driver") or f["label"], f["h"], f["m"], f["place"]
    night = ", through the 00:00–05:00 window" if f.get("night") else ""
    night_hi = ", रात 12 से 5 बजे के बीच" if f.get("night") else ""
    night_kn = ", ರಾತ್ರಿ 12 ರಿಂದ 5 ರ ನಡುವೆ" if f.get("night") else ""
    harsh = f" Harsh braking is {_n(f.get('ratio'))}× this driver's normal." if f.get("harsh") and f.get("ratio") else ""
    harsh_hi = f" अचानक ब्रेक सामान्य से {_n(f.get('ratio'))} गुना हैं।" if f.get("harsh") and f.get("ratio") else ""
    harsh_kn = f" ಹಠಾತ್ ಬ್ರೇಕ್ ಸಾಮಾನ್ಯಕ್ಕಿಂತ {_n(f.get('ratio'))} ಪಟ್ಟು ಹೆಚ್ಚು." if f.get("harsh") and f.get("ratio") else ""
    return {
        "en": f"{name} has driven {h} h {m:02d} min without a 30-minute break near {place}{night}.{harsh}",
        "hi": f"{name} बिना 30 मिनट के विश्राम के {h} घंटे {m} मिनट से {place} के पास गाड़ी चला रहे हैं{night_hi}।{harsh_hi}",
        "kn": f"{name} 30 ನಿಮಿಷದ ವಿರಾಮವಿಲ್ಲದೆ {h} ಗಂಟೆ {m} ನಿಮಿಷ {place} ಬಳಿ ಚಾಲನೆ ಮಾಡುತ್ತಿದ್ದಾರೆ{night_kn}.{harsh_kn}",
    }


def crash(f: dict) -> dict:
    g, label, place, hosp, km = _n(f["g"]), f["label"], f["place"], f.get("hospital", ""), f.get("hospital_km", 0)
    sos = " SOS pressed." if f.get("sos") else ""
    sos_hi = " SOS दबाया गया।" if f.get("sos") else ""
    sos_kn = " SOS ಒತ್ತಲಾಗಿದೆ." if f.get("sos") else ""
    return {
        "en": f"{label} recorded a {g} g impact near {place}, stopped and has not moved.{sos} Nearest hospital: {hosp}, {km} km.",
        "hi": f"{label} में {place} के पास {g} g का झटका दर्ज हुआ, गाड़ी रुकी है और हिल नहीं रही।{sos_hi} निकटतम अस्पताल: {hosp}, {km} किमी।",
        "kn": f"{label} {place} ಬಳಿ {g} g ಆಘಾತ ದಾಖಲಿಸಿದೆ, ವಾಹನ ನಿಂತಿದೆ ಮತ್ತು ಚಲಿಸುತ್ತಿಲ್ಲ.{sos_kn} ಹತ್ತಿರದ ಆಸ್ಪತ್ರೆ: {hosp}, {km} ಕಿ.ಮೀ.",
    }


STATE_HI = {"parked": "पार्क अवस्था में", "charging": "चार्जिंग के दौरान", "driving": "चलते समय"}
STATE_KN = {"parked": "ನಿಲ್ಲಿಸಿದ್ದಾಗ", "charging": "ಚಾರ್ಜ್ ಆಗುವಾಗ", "driving": "ಚಲಿಸುವಾಗ"}


def ev_thermal(f: dict) -> dict:
    mod, rate, dv, label, place, st = f.get("module") or "?", _n(f["rate"]), f["dv"], f["label"], f["place"], f.get("state", "parked")
    return {
        "en": f"Module {mod} in {label} is heating {rate} °C/min while {st} at {place}. Similar {st} packs are flat. Cell-voltage spread is {dv} mV.",
        "hi": f"{label} का मॉड्यूल {mod}, {place} पर {STATE_HI.get(st, '')} {rate} °C प्रति मिनट गर्म हो रहा है। समान पैक स्थिर हैं। सेल-वोल्टेज अंतर {dv} mV है।",
        "kn": f"{label} ನ ಮಾಡ್ಯೂಲ್ {mod}, {place} ನಲ್ಲಿ {STATE_KN.get(st, '')} ನಿಮಿಷಕ್ಕೆ {rate} °C ಬಿಸಿಯಾಗುತ್ತಿದೆ. ಅದೇ ಸ್ಥಿತಿಯ ಇತರ ಪ್ಯಾಕ್‌ಗಳು ಸ್ಥಿರವಾಗಿವೆ. ಸೆಲ್ ವೋಲ್ಟೇಜ್ ವ್ಯತ್ಯಾಸ {dv} mV.",
    }


def breakdown(f: dict) -> dict:
    rate, eta, label, place = _n(f["rate"], 2), f["eta"], f["label"], f["place"]
    dtc = f" Fan-clutch fault SPN {f['spn']} is active." if f.get("spn") == 977 else (f" Fault SPN {f['spn']} is active." if f.get("spn") else "")
    dtc_hi = f" फ़ॉल्ट SPN {f['spn']} सक्रिय है।" if f.get("spn") else ""
    dtc_kn = f" ದೋಷ SPN {f['spn']} ಸಕ್ರಿಯವಾಗಿದೆ." if f.get("spn") else ""
    return {
        "en": f"Coolant in {label} is rising {rate} °C/min near {place} and will reach 105 °C in about {eta} min.{dtc}",
        "hi": f"{label} का कूलेंट {place} के पास {rate} °C प्रति मिनट बढ़ रहा है और लगभग {eta} मिनट में 105 °C तक पहुँचेगा।{dtc_hi}",
        "kn": f"{label} ನ ಕೂಲೆಂಟ್ {place} ಬಳಿ ನಿಮಿಷಕ್ಕೆ {rate} °C ಏರುತ್ತಿದೆ, ಸುಮಾರು {eta} ನಿಮಿಷದಲ್ಲಿ 105 °C ತಲುಪಲಿದೆ.{dtc_kn}",
    }


def overload(f: dict) -> dict:
    gross, permit, fine, label, place = _n(f["gross"]), _n(f["permit"]), f["fine_txt"], f["label"], f["place"]
    return {
        "en": f"{label} is leaving {place} at {gross} t on a {permit} t permit. Fine exposure ₹{fine} under MV Act s.194(1).",
        "hi": f"{label} {place} से {gross} टन वज़न के साथ निकल रहा है, जबकि परमिट {permit} टन का है। MV एक्ट धारा 194(1) के तहत ₹{fine} जुर्माने का जोखिम।",
        "kn": f"{label} {place} ನಿಂದ {gross} ಟನ್ ತೂಕದೊಂದಿಗೆ ಹೊರಡುತ್ತಿದೆ, ಪರ್ಮಿಟ್ {permit} ಟನ್ ಮಾತ್ರ. MV ಕಾಯ್ದೆ ಸೆಕ್ಷನ್ 194(1) ಅಡಿ ₹{fine} ದಂಡದ ಅಪಾಯ.",
    }


TEMPLATES = {
    "FUEL_THEFT": fuel_theft, "MICRO_SIPHON": micro_siphon, "SHORT_FILL": short_fill, "CARGO_TAMPER": cargo_tamper,
    "DRIVER_FATIGUE": fatigue, "CRASH": crash, "EV_THERMAL_PRECURSOR": ev_thermal, "BREAKDOWN_RISK": breakdown, "OVERLOAD": overload,
}


def nudge_text(playbook: str, f: dict) -> tuple[dict, str] | None:
    if playbook == "DRIVER_FATIGUE":
        park = f.get("park") or "the next fuel station"
        km = _n(f.get("park_km"))
        return ({"en": f"Please take a 30-minute break. Safe parking at {park}, {km} km.",
                 "hi": f"कृपया 30 मिनट आराम करें। {park} पर सुरक्षित पार्किंग, {km} किमी।",
                 "kn": f"ದಯವಿಟ್ಟು 30 ನಿಮಿಷ ವಿಶ್ರಾಂತಿ ಪಡೆಯಿರಿ. {park} ನಲ್ಲಿ ಸುರಕ್ಷಿತ ಪಾರ್ಕಿಂಗ್, {km} ಕಿ.ಮೀ."}, "warn")
    if playbook == "EV_THERMAL_PRECURSOR":
        return ({"en": "Battery overheating. Stop, switch off, step away from the vehicle and keep people back. Help is coming.",
                 "hi": "बैटरी ज़्यादा गर्म हो रही है। गाड़ी रोकें, बंद करें, उससे दूर हटें और लोगों को दूर रखें। मदद आ रही है।",
                 "kn": "ಬ್ಯಾಟರಿ ಅತಿಯಾಗಿ ಬಿಸಿಯಾಗುತ್ತಿದೆ. ವಾಹನ ನಿಲ್ಲಿಸಿ, ಆಫ್ ಮಾಡಿ, ದೂರ ಸರಿಯಿರಿ ಮತ್ತು ಜನರನ್ನು ದೂರವಿಡಿ. ಸಹಾಯ ಬರುತ್ತಿದೆ."}, "critical")
    if playbook == "CRASH":
        return ({"en": "Collision detected. If safe, switch on hazard lights and contact emergency services or your dispatcher.",
                 "hi": "टक्कर का पता चला। सुरक्षित हो तो हैज़र्ड लाइट चालू करें और आपातकालीन सेवाओं या डिस्पैचर से संपर्क करें।",
                 "kn": "ಡಿಕ್ಕಿ ಪತ್ತೆಯಾಗಿದೆ. ಸುರಕ್ಷಿತವಾಗಿದ್ದರೆ ಹಜಾರ್ಡ್ ಲೈಟ್ ಆನ್ ಮಾಡಿ, ತುರ್ತು ಸೇವೆ ಅಥವಾ ಡಿಸ್ಪ್ಯಾಚರ್ ಸಂಪರ್ಕಿಸಿ."}, "critical")
    if playbook == "BREAKDOWN_RISK":
        return ({"en": f"Engine temperature rising fast. Ease off and stop at a lay-by to cool within {f.get('eta', 10)} min.",
                 "hi": f"इंजन का तापमान तेज़ी से बढ़ रहा है। रफ़्तार कम करें और {f.get('eta', 10)} मिनट में किसी ले-बाय पर रुककर ठंडा होने दें।",
                 "kn": f"ಎಂಜಿನ್ ತಾಪಮಾನ ವೇಗವಾಗಿ ಏರುತ್ತಿದೆ. ವೇಗ ಕಡಿಮೆ ಮಾಡಿ, {f.get('eta', 10)} ನಿಮಿಷದೊಳಗೆ ಬದಿಯಲ್ಲಿ ನಿಲ್ಲಿಸಿ ತಣ್ಣಗಾಗಲು ಬಿಡಿ."}, "warn")
    if playbook == "OVERLOAD":
        return ({"en": f"Vehicle is {_n(f.get('over'))} t over permit. Stop at the nearest weighbridge before continuing.",
                 "hi": f"गाड़ी परमिट से {_n(f.get('over'))} टन ज़्यादा भरी है। आगे बढ़ने से पहले नज़दीकी धर्मकांटे पर रुकें।",
                 "kn": f"ವಾಹನ ಪರ್ಮಿಟ್‌ಗಿಂತ {_n(f.get('over'))} ಟನ್ ಹೆಚ್ಚು ತುಂಬಿದೆ. ಮುಂದುವರಿಯುವ ಮೊದಲು ಹತ್ತಿರದ ತೂಕ ಕೇಂದ್ರದಲ್ಲಿ ನಿಲ್ಲಿಸಿ."}, "warn")
    return None


class Narrator(Stage):
    name = "narrator"
    inputs = ["incidents"]

    async def setup(self) -> None:
        self.nudged: set[str] = set()
        self.count = 0

    async def handle(self, topic: str, rec: Record):
        inc = dict(rec.value)
        facts = (inc.get("_internal") or {}).get("facts") or {}
        tpl = TEMPLATES.get(inc["playbook"])
        if tpl:
            try:
                inc["narrative"] = tpl(facts)
            except (KeyError, TypeError, ValueError) as e:
                self.log.warning("narrative fallback for %s: %s", inc["id"], e)
                inc["narrative"] = {lang: inc["title"] for lang in ("en", "hi", "kn")}
        ln = inc.get("_ln") or []
        now = int(self.ctx.clock() * 1000)
        if ln:
            inc["latency_ms"] = max(0, now - ln[0][1])
        self.count += 1
        outs: list[Out] = [("incidents.narrated", inc["vehicle_id"], inc)]
        if inc["id"] not in self.nudged and inc["status"] in ("OPEN", "ESCALATED", "UPDATED"):
            n = nudge_text(inc["playbook"], facts)
            if n:
                self.nudged.add(inc["id"])
                texts, level = n
                lang = facts.get("lang", "en")
                outs.append(("nudges", inc["vehicle_id"], {"schema": "nudge.v1", "vehicle_id": inc["vehicle_id"], "lang": lang,
                                                           "text": texts.get(lang, texts["en"]), "text_en": texts["en"], "level": level,
                                                           "ts": inc["updated_at"], "incident_id": inc["id"]}))
        return outs

    def extra_metrics(self) -> dict:
        return {"narrated": self.count, "nudges": len(self.nudged)}
