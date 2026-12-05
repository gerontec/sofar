#!/usr/bin/env python3
"""Build icd10.heissa.de: which diagnoses rise and fall in Germany.

Two tabs (hospital first, outpatient second; tab in the URL hash as tab=kh|amb):
1. Outpatient: share of the population with at least one outpatient diagnosis per
   three-character ICD code, BARMER Arztreport via bifg.de (wagodb.amb_diagnose, 2010+), by sex or age group.
2. Inpatient: hospital cases per 100,000 inhabitants grouped by the first letter of the main diagnosis,
   Destatis GENESIS 23131-0002 (wagodb.kh_genesis, three-character codes, 2019+, one source, all
   hospitals incl. psychiatry), age buckets / kh_einwohner_alter, totals / kh_einwohner; under each
   group the three-character code that contributed most; static table of frequent single codes
   (>= MIN_RATE per 100k in every year).
Both tables are refreshed monthly by cron on the dell (genesis23131_2db.py, bifg_ambulant2db.py).

Runs on the dell (wagodb, credentials from ~/.my.cnf group [wagodb]); writes out/index.html (de) and
out/en/index.html (en) (data embedded as JSON) and copies www/app.js (rendering + filters, no inline script).
Deploy: ./deploy.sh (rsync to heissa /var/www/icd10).
"""
import datetime
import html
import json
import os
import re
import shutil

import pymysql

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
KH_TABLE = "23131-0002"  # Destatis GENESIS: main diagnosis x sex x age, 2019+
START_YEARS = [2019, 2020, 2022, 2023]  # selectable start years (inpatient)
AMB_STARTS = [2010, 2015, 2019, 2022]  # selectable start years (outpatient)
AMB_EXCLUDE = ["Z01"]  # coding artifact (11.7 % -> 54.8 % 2019-2025), not ranked
AMB_NOTE = {  # codes that are no disease: marked in legend, table and tooltip (still ranked)
    "Z25": {"de": "keine Krankheit: selektiert Gesunde, die im Jahr geimpft wurden (z. B. Grippe)",
            "en": "no disease: selects healthy persons vaccinated in the year (e.g. influenza)"},
}
MIN_RATE = 100
DETAIL_BIG, DETAIL_ALL, DETAIL_AGE = 8, 4, 2  # candidate codes per group for the top contributor
AGE_BOUNDS = [0, 1, 5, 10, 15, 20, 25, 30, 35, 40, 45, 50, 55, 60, 65, 70, 75, 80, 85, 90]  # last open
GROUPS = {
    "de": {
        "A": "Infektionen (A00–A99)", "B": "Infektionen, Parasiten (B00–B99)",
        "C": "Krebs, bösartige Neubildungen", "D": "Gutartige/In-situ-Neubildungen, Blut, Immunsystem",
        "E": "Stoffwechsel, Hormone, Ernährung", "F": "Psychische und Verhaltensstörungen",
        "G": "Nervensystem", "H": "Auge und Ohr", "I": "Herz und Kreislauf", "J": "Atemwege",
        "K": "Verdauung", "L": "Haut", "M": "Muskeln, Skelett, Bindegewebe", "N": "Niere, Harnwege, Geschlechtsorgane",
        "O": "Schwangerschaft, Geburt", "P": "Perinatalperiode (Neugeborene)", "Q": "Angeborene Fehlbildungen",
        "R": "Symptome, abnorme Befunde", "S": "Verletzungen (Körperregionen)", "T": "Verletzungen, Vergiftungen (sonstige)",
        "U": "Sonderzwecke (u. a. COVID-19)", "Z": "Kontakt mit dem Gesundheitswesen (z. B. Geburt)",
    },
    "en": {
        "A": "Infections (A00–A99)", "B": "Infections, parasites (B00–B99)",
        "C": "Cancer, malignant neoplasms", "D": "Benign/in-situ neoplasms, blood, immune system",
        "E": "Endocrine, nutritional, metabolic", "F": "Mental and behavioural disorders",
        "G": "Nervous system", "H": "Eye and ear", "I": "Heart and circulatory system", "J": "Respiratory system",
        "K": "Digestive system", "L": "Skin", "M": "Musculoskeletal system, connective tissue",
        "N": "Kidney, urinary and genital organs", "O": "Pregnancy, childbirth", "P": "Perinatal period (newborns)",
        "Q": "Congenital malformations", "R": "Symptoms, abnormal findings", "S": "Injuries (body regions)",
        "T": "Injuries, poisoning (other)", "U": "Special purposes (incl. COVID-19)",
        "Z": "Contact with health services (e.g. birth)",
    },
}
SHORT = {  # chart labels (line ends)
    "de": {"A": "Infektionen", "B": "Infektionen/Parasiten", "C": "Krebs", "D": "Gutartige Neubild., Blut",
           "E": "Stoffwechsel", "F": "Psyche", "G": "Nervensystem", "H": "Auge, Ohr", "I": "Herz, Kreislauf",
           "J": "Atemwege", "K": "Verdauung", "L": "Haut", "M": "Muskeln, Skelett", "N": "Niere, Harnwege",
           "O": "Schwangerschaft", "P": "Neugeborene", "Q": "Fehlbildungen", "R": "Symptome",
           "S": "Verletzungen", "T": "Verletzungen/Vergiftung", "U": "Sonderzwecke", "Z": "Kontakt (z. B. Geburt)"},
    "en": {"A": "Infections", "B": "Infections/parasites", "C": "Cancer", "D": "Benign neoplasms, blood",
           "E": "Metabolic", "F": "Mental", "G": "Nervous system", "H": "Eye, ear", "I": "Heart, circulation",
           "J": "Respiratory", "K": "Digestive", "L": "Skin", "M": "Musculoskeletal", "N": "Kidney, urinary",
           "O": "Pregnancy", "P": "Newborns", "Q": "Malformations", "R": "Symptoms",
           "S": "Injuries", "T": "Injuries/poisoning", "U": "Special purposes", "Z": "Contact (e.g. birth)"},
}
# English ICD-10 titles (WHO) for the single-code table; other codes fall back to the German text
ICD_EN = {
    "A09": "Other gastroenteritis and colitis of infectious and unspecified origin", "A41": "Other sepsis",
    "C16": "Malignant neoplasm of stomach", "C18": "Malignant neoplasm of colon",
    "C20": "Malignant neoplasm of rectum", "C25": "Malignant neoplasm of pancreas",
    "C34": "Malignant neoplasm of bronchus and lung", "C43": "Malignant melanoma of skin",
    "C44": "Other malignant neoplasms of skin", "C50": "Malignant neoplasm of breast",
    "C61": "Malignant neoplasm of prostate", "C67": "Malignant neoplasm of bladder",
    "C78": "Secondary malignant neoplasm of respiratory and digestive organs",
    "C79": "Secondary malignant neoplasm of other and unspecified sites",
    "E03": "Other hypothyroidism", "E04": "Other nontoxic goitre", "E11": "Type 2 diabetes mellitus",
    "E66": "Obesity", "E78": "Disorders of lipoprotein metabolism and other lipidaemias", "E86": "Volume depletion",
    "F10": "Mental and behavioural disorders due to use of alcohol", "F20": "Schizophrenia",
    "F32": "Depressive episode", "F33": "Recurrent depressive disorder", "F41": "Other anxiety disorders",
    "F43": "Reaction to severe stress, and adjustment disorders", "F45": "Somatoform disorders",
    "G40": "Epilepsy", "G45": "Transient cerebral ischaemic attacks and related syndromes", "G47": "Sleep disorders",
    "H25": "Senile cataract", "H40": "Glaucoma", "H52": "Disorders of refraction and accommodation",
    "I10": "Essential (primary) hypertension", "I20": "Angina pectoris", "I21": "Acute myocardial infarction",
    "I25": "Chronic ischaemic heart disease", "I26": "Pulmonary embolism", "I35": "Nonrheumatic aortic valve disorders",
    "I48": "Atrial fibrillation and flutter", "I50": "Heart failure", "I63": "Cerebral infarction",
    "I70": "Atherosclerosis", "J06": "Acute upper respiratory infections of multiple and unspecified sites",
    "J18": "Pneumonia, organism unspecified", "J20": "Acute bronchitis",
    "J44": "Other chronic obstructive pulmonary disease", "J45": "Asthma",
    "K21": "Gastro-oesophageal reflux disease", "K40": "Inguinal hernia", "K42": "Umbilical hernia",
    "K56": "Paralytic ileus and intestinal obstruction without hernia", "K57": "Diverticular disease of intestine",
    "K80": "Cholelithiasis", "M16": "Coxarthrosis [arthrosis of hip]", "M17": "Gonarthrosis [arthrosis of knee]",
    "M47": "Spondylosis", "M48": "Other spondylopathies", "M51": "Other intervertebral disc disorders",
    "M54": "Dorsalgia", "N18": "Chronic kidney disease", "N20": "Calculus of kidney and ureter",
    "N39": "Other disorders of urinary system", "N40": "Hyperplasia of prostate",
    "N95": "Menopausal and other perimenopausal disorders", "O80": "Single spontaneous delivery",
    "R10": "Abdominal and pelvic pain", "R26": "Abnormalities of gait and mobility", "R42": "Dizziness and giddiness",
    "R51": "Headache", "R55": "Syncope and collapse", "S06": "Intracranial injury", "S72": "Fracture of femur",
    "S82": "Fracture of lower leg, including ankle", "T84": "Complications of internal orthopaedic prosthetic devices",
    "Z00": "General examination of persons without complaint or reported diagnosis",
    "Z01": "Other special examinations of persons without complaint or reported diagnosis",
    "Z12": "Special screening examination for neoplasms",
    "Z25": "Need for immunization against other single viral diseases",
    "Z38": "Liveborn infants according to place of birth",
    "Z71": "Persons encountering health services for other counselling and medical advice",
}


def q(cur, sql, args=None):
    cur.execute(sql, args)
    return cur.fetchall()


def fmt(x, nd=1):
    s = f"{x:,.{nd}f}"
    return s.replace(",", "X").replace(".", ",").replace("X", ".")


def e(s):
    return html.escape(str(s))


def bucket(age_from):
    """Index of the age bucket for a Destatis age group starting at age_from (15-18/18-20 -> 15, 95+ -> 90)."""
    return max(i for i, b in enumerate(AGE_BOUNDS) if b <= age_from)


def main():
    con = pymysql.connect(read_default_file=os.path.expanduser("~/.my.cnf"),
                          read_default_group="wagodb", database="wagodb")
    cur = con.cursor()
    krows = q(cur, """SELECT jahr, SUBSTRING(icd_code, 7), altersgruppe, faelle FROM kh_genesis
                      WHERE tabelle=%s AND icd_ebene='ICD10C' AND geschlecht='INSG'
                      AND icd_code REGEXP '^ICD10-[A-Z][0-9][0-9]$'""", (KH_TABLE,))
    gtext = dict(q(cur, """SELECT DISTINCT SUBSTRING(icd_code, 7), icd_text FROM kh_genesis
                           WHERE tabelle=%s AND icd_ebene='ICD10C'""", (KH_TABLE,)))
    text = dict(gtext, **dict(q(cur, "SELECT Kode, Hauptdiagnose FROM kh_icd4_text WHERE CHAR_LENGTH(Kode)=3")))
    pop_tot = {int(j): int(n) for j, n in q(cur, "SELECT jahr, einwohner FROM kh_einwohner")}
    pop_age_rows = q(cur, "SELECT jahr, alter_von, einwohner FROM kh_einwohner_alter")
    amb_rows = q(cur, """SELECT jahr, icd3, titel, geschlecht, altersgruppe, anteil_proz FROM amb_diagnose""")
    con.close()

    # inpatient: three-character codes, all ages and by age bucket
    code_tot, code_age = {}, {}
    for j, k, a, f in krows:
        j, f = int(j), int(f or 0)
        if k[0] not in GROUPS["de"]:
            continue
        if a == "INSG":
            code_tot.setdefault(k, {})[j] = f
        else:
            code_age.setdefault(k, {}).setdefault(j, [0] * len(AGE_BOUNDS))[bucket(int(a[3:6]))] += f
    years = sorted({y for v in code_tot.values() for y in v})
    tot, age = {}, {}
    for k, v in code_tot.items():
        for y, f in v.items():
            tot.setdefault(k[0], {}).setdefault(y, 0)
            tot[k[0]][y] += f
    for k, v in code_age.items():
        for y, b in v.items():
            acc = age.setdefault(k[0], {}).setdefault(y, [0] * len(AGE_BOUNDS))
            for i, f in enumerate(b):
                acc[i] += f
    pop_age = {}
    for j, a, n in pop_age_rows:
        if int(j) in years:
            pop_age.setdefault(int(j), [0] * len(AGE_BOUNDS))[bucket(int(a))] += int(n)
    # consistency: age buckets must add up to the all-ages totals
    for L in age:
        for j in age[L]:
            diff = abs(sum(age[L][j]) - tot[L][j])
            assert diff <= 0.001 * tot[L][j] + 5, (L, j, sum(age[L][j]), tot[L][j])
    starts = [y for y in START_YEARS if y in years and y < years[-1]]

    detail = detail_codes(code_tot, code_age, pop_tot, pop_age, years, starts, text)

    data = {
        "detail": detail,
        "icdEn": ICD_EN,
        "years": years, "starts": starts, "groups": GROUPS, "short": SHORT,
        "tot": {L: {str(y): v[y] for y in years if y in v} for L, v in tot.items()},
        "pop": {str(y): pop_tot[y] for y in years},
        "ageBounds": AGE_BOUNDS,
        "age": {L: {str(y): v[y] for y in years if y in v} for L, v in age.items()},
        "popAge": {str(y): pop_age[y] for y in years},
        "amb": amb_data(amb_rows),
    }

    y0, y1 = years[0], years[-1]
    rate = lambda k, y: code_tot[k][y] / pop_tot[y] * 1e5
    codes = []
    for k, v in code_tot.items():
        if any(y not in v for y in years) or min(rate(k, y) for y in years) < MIN_RATE:
            continue
        codes.append((k, rate(k, y0), rate(k, y1), rate(k, y1) - rate(k, y0),
                      100 * (rate(k, y1) / rate(k, y0) - 1), text.get(k)))
    codes.sort(key=lambda r: -r[3])

    os.makedirs(OUT, exist_ok=True)
    shutil.copy(os.path.join(HERE, "www", "app.js"), os.path.join(OUT, "app.js"))
    shutil.copytree(os.path.join(HERE, "www", "assets"), os.path.join(OUT, "assets"), dirs_exist_ok=True)
    for lang, path in (("de", "index.html"), ("en", os.path.join("en", "index.html"))):
        os.makedirs(os.path.dirname(os.path.join(OUT, path)), exist_ok=True)
        with open(os.path.join(OUT, path), "w", encoding="utf-8") as f:
            f.write(page(data, codes[:10], years, lang))
    print("groups", len(tot), "years", years, "codes", len(codes), "detail codes", len(detail),
          "amb codes", len(data["amb"]["t"]), "json kB", len(json.dumps(data, separators=(",", ":"))) // 1024)


def amb_data(rows):
    """Outpatient shares (percent of the population with >= 1 diagnosis) per code, slice and year."""
    years = sorted({int(r[0]) for r in rows})
    slices = [("I", "Insgesamt"), ("W", "Insgesamt"), ("M", "Insgesamt")]
    slices += sorted({("I", r[4]) for r in rows if r[3] == "I" and r[4] != "Insgesamt"},
                     key=lambda s: int(re.match(r"\d+", s[1]).group()))
    idx = {s: i for i, s in enumerate(slices)}
    vals, titles = {}, {}
    for j, k, t, sex, a, v in rows:
        titles[k] = t
        series = vals.setdefault(k, [[None] * len(years) for _ in slices])
        series[idx[(sex, a)]][years.index(int(j))] = None if v is None else float(v)
    return {"years": years, "starts": [y for y in AMB_STARTS if y in years], "exclude": AMB_EXCLUDE, "note": AMB_NOTE,
            "slices": [[sx, a] for sx, a in slices], "t": titles, "v": vals}


def detail_codes(code_tot, code_age, pop_tot, pop_age, years, starts, text):
    """Single codes per group that can be the largest contributor for some filter.

    Candidates per first letter: the DETAIL_BIG largest codes, the DETAIL_ALL largest increases and
    decreases (all ages, for every start year), and the DETAIL_AGE largest increases and decreases
    per age bucket (from the first year). app.js picks the top contributor among them for the filter.
    Returns {code: {"t": title, "tot": {year: cases}, "age": {year: [cases per bucket]}}}."""
    y1 = years[-1]
    rate = lambda k, y: code_tot[k].get(y, 0) / pop_tot[y] * 1e5
    by_letter = {}
    for k in code_tot:
        by_letter.setdefault(k[0], []).append(k)
    keep = set()
    zero = [0] * len(AGE_BOUNDS)
    for L, ks in by_letter.items():
        keep |= set(sorted(ks, key=lambda k: -rate(k, y1))[:DETAIL_BIG])
        for y0 in starts:
            d = sorted(ks, key=lambda k: rate(k, y1) - rate(k, y0))
            keep |= set(d[:DETAIL_ALL]) | set(d[-DETAIL_ALL:])
        for b in range(len(AGE_BOUNDS)):
            # rank by the change of the rate per 100k in this bucket (population changes too)
            brate = lambda k, y: code_age.get(k, {}).get(y, zero)[b] / pop_age[y][b]
            d = sorted(ks, key=lambda k: brate(k, y1) - brate(k, years[0]))
            keep |= set(d[:DETAIL_AGE]) | set(d[-DETAIL_AGE:])
    out = {}
    for k in sorted(keep):
        out[k] = {"t": text.get(k) or "",
                  "tot": {str(y): code_tot[k][y] for y in years if y in code_tot[k]},
                  "age": {str(y): code_age[k][y] for y in years if y in code_age.get(k, {})}}
    return out


TEXT = {
    "de": {
        "title": "Welche Diagnosen zu- und abnehmen – ambulant und im Krankenhaus – heissa.de",
        "desc": "Ambulante Diagnosen (Anteil der Bevölkerung, BARMER-Arztreport) und Krankenhausfälle je 100.000 Einwohner nach ICD-10 (Destatis), Deutschland, nach Alter und Geschlecht filterbar.",
        "h1": "Welche Diagnosen zu- und abnehmen",
        "sub": "Deutschland, ICD-10: im Krankenhaus und ambulant (Arztpraxen)",
        "tab_kh": "Krankenhaus", "tab_amb": "Ambulant",
        "amb_h": "Ambulant: Anteil der Bevölkerung mit Diagnose",
        "amb_p": "Anteil der Bevölkerung in %, der im Jahr mindestens einmal ambulant (Arztpraxis, Hochschulambulanz) diese Diagnose erhielt. Dreistellige ICD-Codes, nur die rund 130 häufigsten Diagnosen und die 25 häufigsten Krebsdiagnosen, die der BARMER-Arztreport veröffentlicht.",
        "who": "Personen", "period": "Zeitraum", "mode": "Anzeige",
        "a_up": "5 größte Zunahmen", "a_down": "5 größte Abnahmen", "a_c": "Krebs: 5 häufigste", "a_i": "Herz/Kreislauf: 5 häufigste",
        "a_allt": "Alle ambulanten Diagnosen",
        "kh_h": "Krankenhaus: Fälle je 100.000 Einwohner nach ICD-10-Gruppe",
        "kh_p": "Vollstationäre Krankenhausfälle nach Hauptdiagnose, gruppiert nach dem ersten Buchstaben des ICD-Codes.",
        "from": "Alter von", "to": "bis unter",
        "up": "5 größte Zunahmen", "down": "5 größte Abnahmen", "all": "alle Gruppen", "ref": "Krebs (C) zum Vergleich",
        "nojs": "Für Diagramme und Filter wird JavaScript benötigt; die Tabelle der Einzeldiagnosen unten funktioniert ohne.",
        "vals": "Werte je 100.000 Einwohner", "allg": "Alle Gruppen",
        "codes_h": "Krankenhaus: häufige Einzeldiagnosen mit der größten Zunahme ({y0}–{y1}, alle Altersgruppen)",
        "codes_p": "Dreistellige ICD-Codes mit mindestens {n} Fällen je 100.000 Einwohner in jedem Jahr; seltene Diagnosen sind ausgeschlossen.",
        "th": ["#", "ICD-10", "Hauptdiagnose", "{y0}", "{y1}", "Zunahme", "in %"],
        "limits": "Daten und Grenzen",
        "notes": [
            "Ambulant: BARMER-Arztreport, Tabelle „Ambulant dokumentierte Diagnosen auf dreistelliger ICD-10-Ebene“ (bifg.de, BARMER Institut für Gesundheitssystemforschung). Daten der BARMER-Versicherten, auf die Bevölkerung Deutschlands hochgerechnet (ab 2024 Zensus 2022). Gezählt sind Personen mit mindestens einer Diagnose im Jahr (ohne Ausschlussdiagnosen), keine Neuerkrankungen.",
            "Z25 ist keine Krankheit. Der Code heißt „Notwendigkeit der Impfung gegen andere einzelne Viruskrankheiten“ (z. B. Grippe), die Praxis gibt ihn aber an, wenn sie impft: Impfungen werden mit Z23–Z27 abgerechnet. Gezählt sind also Personen, die im Jahr mindestens einmal so geimpft wurden; der Code selektiert damit überwiegend Gesunde. Sein Anstieg zeigt mehr Impfungen, keine Krankheitszunahme; er ist in Legende und Tabelle gekennzeichnet.",
            "Z01 (sonstige spezielle Untersuchungen) steigt von 11,7 % (2019) auf rund 55 % (2025); das ist eine Änderung der Kodierung, keine Krankheitsentwicklung. Z01 steht deshalb in keiner Rangfolge, nur in der Tabelle.",
            "Ambulante Anteile (Personen) und Krankenhausfälle (Fälle je 100.000) sind verschiedene Maße und lassen sich nicht addieren. Ambulante Anteile verschiedener Codes darf man nicht zusammenzählen, weil eine Person mehrere Diagnosen haben kann.",
            "Krankenhaus: Destatis, Diagnosen der Krankenhauspatienten (EVAS 23131), GENESIS-Tabelle 23131-0002, alle Krankenhäuser einschließlich Psychiatrie, vollstationär, nach Hauptdiagnose (ICD-10-GM, dreistellig). Gezählt sind Fälle, keine Personen. Gruppen = erster Buchstabe des Codes; D und H umfassen je zwei ICD-Kapitel.",
            "Z25 im Krankenhaus (Hauptdiagnose „Notwendigkeit der Impfung gegen andere einzelne Viruskrankheiten“): 2023 56 Fälle, 2024 1.207, 2025 3.868, davon 99,7 % Säuglinge unter 1 Jahr. Das ist Kodierpraxis: Die Empfehlung zur RSV-Prophylaxe gilt bundesweit. Gäbe es deswegen echte Aufnahmen, wären sie gleichmäßig verteilt. Stattdessen hat Hamburg 626 Fälle und Berlin mit doppelt so vielen Geburten nur 3; Hessen, Schleswig-Holstein und fast der ganze Osten liegen bei null. Hamburg springt innerhalb eines Jahres von 5 auf 626. Das deutet auf einzelne Häuser, Klinikverbünde oder regionale Abrechnungsabsprachen (Destatis GENESIS 23131-0011, Säuglinge nach Bundesland).",
            "Krebs wird zunehmend ambulant behandelt (Chemotherapie in Praxen und Ambulanzen, teilstationär). Ein Rückgang der Krankenhausfälle mit Krebs-Hauptdiagnose bedeutet daher nicht weniger Krebs; ambulant steigen die Krebsanteile.",
            "2020 und 2021 waren Coronajahre mit verschobenen planbaren Eingriffen und wenig Atemwegsinfekten; ein Teil der Veränderungen ist Rückkehr zum Normalniveau.",
            "Einwohner: Jahresdurchschnitt laut Destatis, je Altersgruppe; bis 2023 auf Grundlage des Zensus 2011, ab 2024 des Zensus 2022 (rund 1 Mio. weniger). 2022 insgesamt = Mittel der fünf Quartalsstände 31.12.2021–31.12.2022, je Altersgruppe = Mittel aus 2021 und 2023, auf diese Summe skaliert.",
            "Diagnosetexte Krankenhaus: ICD-10-GM Version 2025, Systematisches Verzeichnis, herausgegeben vom Bundesinstitut für Arzneimittel und Medizinprodukte (BfArM). Die Erstellung erfolgt unter Verwendung der maschinenlesbaren Fassung des Bundesinstituts für Arzneimittel und Medizinprodukte (BfArM). Diagnosetexte ambulant: wie im BARMER-Arztreport.",
            "Beide Datenquellen werden monatlich neu abgerufen.",
        ],
        "stand": "Stand", "pct": " %",
    },
    "en": {
        "title": "Which diagnoses are rising and falling – outpatient and in hospital – heissa.de",
        "desc": "Outpatient diagnoses (share of the population, BARMER Arztreport) and hospital cases per 100,000 inhabitants by ICD-10 (Destatis), Germany, filterable by age and sex.",
        "h1": "Which diagnoses are rising and falling",
        "sub": "Germany, ICD-10: in hospital and in outpatient care (doctors' practices)",
        "tab_kh": "Hospital", "tab_amb": "Outpatient",
        "amb_h": "Outpatient: share of the population with a diagnosis",
        "amb_p": "Share of the population in % who received this diagnosis at least once in the year in outpatient care (doctors' practices, university outpatient clinics). Three-character ICD codes, only the about 130 most frequent diagnoses and the 25 most frequent cancer diagnoses published by the BARMER Arztreport.",
        "who": "Persons", "period": "Period", "mode": "Show",
        "a_up": "5 largest increases", "a_down": "5 largest decreases", "a_c": "Cancer: 5 most frequent", "a_i": "Heart/circulation: 5 most frequent",
        "a_allt": "All outpatient diagnoses",
        "kh_h": "Hospital: cases per 100,000 inhabitants by ICD-10 group",
        "kh_p": "Inpatient hospital cases by main diagnosis, grouped by the first letter of the ICD code.",
        "from": "Age from", "to": "to under",
        "up": "5 largest increases", "down": "5 largest decreases", "all": "all groups", "ref": "Cancer (C) for comparison",
        "nojs": "The charts and filters need JavaScript; the table of single diagnoses below works without it.",
        "vals": "Values per 100,000 inhabitants", "allg": "All groups",
        "codes_h": "Hospital: frequent single diagnoses with the largest increase ({y0}–{y1}, all ages)",
        "codes_p": "Three-character ICD codes with at least {n} cases per 100,000 inhabitants in every year; rare diagnoses are excluded.",
        "th": ["#", "ICD-10", "Main diagnosis", "{y0}", "{y1}", "Increase", "in %"],
        "limits": "Data and limitations",
        "notes": [
            "Outpatient: BARMER Arztreport, table “Ambulant dokumentierte Diagnosen auf dreistelliger ICD-10-Ebene” (bifg.de, BARMER Institute for Health System Research). Data of BARMER insurees, extrapolated to the population of Germany (from 2024 census 2022). Counted are persons with at least one diagnosis in the year (without excluded diagnoses), not new diseases.",
            "Z25 is no disease. The code is called “need for immunization against other single viral diseases” (e.g. influenza), but practices enter it when they vaccinate: vaccinations are billed with Z23–Z27. Counted are therefore persons vaccinated this way at least once in the year; the code thus selects mostly healthy persons. Its rise shows more vaccinations, not more disease; it is marked in the legend and the table.",
            "Z01 (other special examinations) rises from 11.7% (2019) to about 55% (2025); this is a change in coding, not a disease trend. Z01 is therefore not ranked, only listed in the table.",
            "Outpatient shares (persons) and hospital cases (cases per 100,000) are different measures and cannot be added. Outpatient shares of different codes must not be summed either, as one person can have several diagnoses.",
            "Hospital: Destatis, Diagnosen der Krankenhauspatienten (EVAS 23131), GENESIS table 23131-0002, all hospitals including psychiatry, inpatient, by main diagnosis (ICD-10-GM, three characters). Counted are cases, not persons. Groups = first letter of the code; D and H each cover two ICD chapters.",
            "Z25 in hospital (main diagnosis “need for immunization against other single viral diseases”): 56 cases in 2023, 1,207 in 2024, 3,868 in 2025, 99.7% of them infants under 1 year. This is coding practice: the recommendation for RSV prophylaxis applies nationwide. Real admissions for it would be spread evenly. Instead, Hamburg has 626 cases and Berlin, with twice as many births, only 3; Hesse, Schleswig-Holstein and almost all of the east are at zero. Hamburg jumps from 5 to 626 within one year. This points to single hospitals, hospital groups or regional billing agreements (Destatis GENESIS 23131-0011, infants by federal state).",
            "Cancer is increasingly treated outside the ward (chemotherapy in practices and outpatient clinics, day care). Fewer hospital cases with a cancer main diagnosis therefore do not mean less cancer; outpatient cancer shares are rising.",
            "2020 and 2021 were COVID years with postponed elective surgery and few respiratory infections; part of the changes is a return to normal levels.",
            "Population: annual average according to Destatis, per age group; up to 2023 based on the 2011 census, from 2024 on the 2022 census (about 1 million fewer). 2022 in total = mean of the five quarter-end values 31.12.2021–31.12.2022, per age group = mean of 2021 and 2023, scaled to this total.",
            "Hospital diagnosis titles: ICD-10-GM version 2025, tabular list, published by the German Federal Institute for Drugs and Medical Devices (BfArM); English titles of the WHO ICD-10 where available. Die Erstellung erfolgt unter Verwendung der maschinenlesbaren Fassung des Bundesinstituts für Arzneimittel und Medizinprodukte (BfArM). Outpatient titles as in the BARMER Arztreport.",
            "Both data sources are fetched again every month.",
        ],
        "stand": "As of", "pct": "%",
    },
}


def fmt_l(x, nd, lang):
    return fmt(x, nd) if lang == "de" else f"{x:,.{nd}f}"


def page(data, codes, years, lang):
    t = TEXT[lang]
    y0, y1 = years[0], years[-1]
    sub = lambda s: s.replace("{y0}", str(y0)).replace("{y1}", str(y1)).replace("{n}", fmt_l(MIN_RATE, 0, lang))
    f = lambda x, nd=1: fmt_l(x, nd, lang)

    def name(r):
        if lang == "de":
            return e(r[5] or "")
        return e(ICD_EN[r[0]]) if r[0] in ICD_EN else e(r[5] or "") + ' <span class="text-body-secondary">(German)</span>'

    coderows = "\n".join(
        f"<tr><td>{i}</td><td>{e(r[0])}</td><td class='wrap'>{name(r)}</td><td class='text-end'>{f(r[1])}</td>"
        f"<td class='text-end'>{f(r[2])}</td><td class='text-end'>{'+' if r[3] >= 0 else ''}{f(r[3])}</td>"
        f"<td class='text-end'>{'+' if r[4] >= 0 else ''}{f(r[4], 0)}{t['pct']}</td></tr>"
        for i, r in enumerate(codes, 1))
    th = "".join(f'<th{" class=\"text-end\"" if i >= 3 else ""}>{sub(h)}</th>' for i, h in enumerate(t["th"]))
    notes = "\n".join(f"<li>{sub(n)}</li>" for n in t["notes"])
    blob = json.dumps(data, ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/")
    today = datetime.date.today().strftime("%d.%m.%Y" if lang == "de" else "%d %b %Y")
    is_de = lang == "de"
    sel = lambda i, lab, extra="": (f'<label class="form-label small mb-0" for="{i}">{lab}</label>'
                                   f'<select class="form-select form-select-sm" id="{i}"{extra}></select>')
    return f"""<!DOCTYPE html>
<html lang="{lang}" data-bs-theme="light">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{sub(t['title'])}</title>
<meta name="description" content="{e(sub(t['desc']))}">
<link rel="alternate" hreflang="de" href="https://icd10.heissa.de/">
<link rel="alternate" hreflang="en" href="https://icd10.heissa.de/en/">
<link rel="stylesheet" href="/assets/bootstrap.min.css">
<style>
/* chart only; layout, forms and tables come from Bootstrap 5.3 */
:root {{ --grid:#e6e6e6; }}
[data-bs-theme=dark] {{ --grid:#383838; }}
.s0 {{ --c:#257de0; }} .s1 {{ --c:#f47230; }} .s2 {{ --c:#00b894; }} .s3 {{ --c:#f2a600; }} .s4 {{ --c:#ee7fac; }}
.sref {{ --c:#8c8c8c; }} .sall {{ --c:#257de0; }}
[data-bs-theme=dark] .s0, [data-bs-theme=dark] .sall {{ --c:#338ced; }} [data-bs-theme=dark] .s1 {{ --c:#e76624; }}
[data-bs-theme=dark] .s2 {{ --c:#00a888; }} [data-bs-theme=dark] .s3 {{ --c:#d28e05; }} [data-bs-theme=dark] .s4 {{ --c:#e24d8b; }}
.chart {{ width:100%; height:auto; }}
.grid {{ stroke:var(--grid); stroke-width:1; }}
.axis {{ stroke:var(--bs-secondary-color); stroke-width:1; }}
.tick, .note {{ fill:var(--bs-secondary-color); font-size:12px; }}
.seam {{ stroke:var(--bs-secondary-color); stroke-width:1; stroke-dasharray:4 4; }}
.line {{ fill:none; stroke:var(--c); stroke-width:2; stroke-linejoin:round; }}
.line.ref {{ stroke-dasharray:6 4; }}
.sall .line {{ stroke-width:1.5; opacity:.75; }}
.ser:hover .line {{ stroke-width:3; opacity:1; }}
.lead {{ stroke:var(--c); stroke-width:1; }}
.dot {{ fill:var(--c); stroke:var(--bs-body-bg); stroke-width:2; }}
.hit {{ fill:transparent; }}
.pt:hover .dot {{ r:6; }}
.lab {{ fill:var(--bs-body-color); font-size:13px; font-weight:600; }}
.lab2 {{ fill:var(--bs-secondary-color); font-weight:400; }}
.sw {{ display:inline-block; width:16px; height:4px; border-radius:2px; background:var(--c); vertical-align:middle; margin-right:6px; }}
.sw.ref {{ background:repeating-linear-gradient(90deg, var(--c) 0 6px, transparent 6px 9px); }}
.table td, .table th {{ white-space:nowrap; }}
.table td.wrap {{ white-space:normal; }}
.table tr.detail td {{ border-top:0; }}
.table tr:has(+ tr.detail) td {{ border-bottom:0; }}
</style>
<script src="/app.js" defer></script>
</head>
<body>
<main class="container py-4" style="max-width:900px">
<div class="d-flex justify-content-between align-items-start gap-3">
<h1 class="h3 mb-1">{t['h1']}</h1>
<nav class="btn-group btn-group-sm flex-shrink-0" aria-label="Sprache / Language">
<a id="lang-de" href="/" hreflang="de" lang="de" class="btn btn-outline-secondary{' active" aria-current="page' if is_de else ''}">DE</a>
<a id="lang-en" href="/en/" hreflang="en" lang="en" class="btn btn-outline-secondary{'' if is_de else ' active" aria-current="page'}">EN</a>
</nav>
</div>
<p class="text-body-secondary mb-3">{t['sub']}</p>
<noscript><div class="alert alert-secondary">{t['nojs']}</div></noscript>
<ul class="nav nav-tabs mb-3" role="tablist" id="tabs">
<li class="nav-item" role="presentation"><button class="nav-link active" id="tab-kh" type="button" role="tab" aria-controls="krankenhaus" aria-selected="true">{t['tab_kh']}</button></li>
<li class="nav-item" role="presentation"><button class="nav-link" id="tab-amb" type="button" role="tab" aria-controls="ambulant" aria-selected="false">{t['tab_amb']}</button></li>
</ul>

<section id="ambulant" role="tabpanel" aria-labelledby="tab-amb">
<h2 class="h5 mt-2">{t['amb_h']}</h2>
<p class="small text-body-secondary mb-2">{t['amb_p']}</p>
<form class="card card-body bg-body-tertiary border-0 mb-2 py-2" id="aFilters">
<div class="row g-2 align-items-end">
<div class="col-12 col-md-4">{sel("aWho", t['who'])}</div>
<div class="col-6 col-md-3">{sel("aPeriod", t['period'])}</div>
<div class="col-6 col-md-5"><label class="form-label small mb-0" for="aMode">{t['mode']}</label><select class="form-select form-select-sm" id="aMode">
<option value="up">{t['a_up']}</option>
<option value="down">{t['a_down']}</option>
<option value="C">{t['a_c']}</option>
<option value="I">{t['a_i']}</option>
</select></div>
</div>
</form>
<p id="aHint" class="small text-body-secondary mb-1"></p>
<ul class="list-unstyled small mb-2" id="aLegend"></ul>
<div id="aChart"></div>
<details class="mt-2"><summary class="small" id="aAllTitle">{t['a_allt']}</summary>
<div class="table-responsive"><table class="table table-sm table-hover small" id="aAll"></table></div>
</details>
</section>

<section id="krankenhaus" role="tabpanel" aria-labelledby="tab-kh">
<h2 class="h5 mt-2">{t['kh_h']}</h2>
<p class="small text-body-secondary mb-2">{t['kh_p']}</p>
<form class="card card-body bg-body-tertiary border-0 mb-2 py-2" id="filters">
<div class="row g-2 align-items-end">
<div class="col-6 col-md-2">{sel("ageFrom", t['from'])}</div>
<div class="col-6 col-md-2">{sel("ageTo", t['to'])}</div>
<div class="col-6 col-md-2">{sel("period", t['period'])}</div>
<div class="col-6 col-md-3"><label class="form-label small mb-0" for="mode">{t['mode']}</label><select class="form-select form-select-sm" id="mode">
<option value="up">{t['up']}</option>
<option value="down">{t['down']}</option>
<option value="all">{t['all']}</option>
</select></div>
<div class="col-12 col-md-3"><div class="form-check mb-1"><input class="form-check-input" type="checkbox" id="ref" checked><label class="form-check-label small" for="ref">{t['ref']}</label></div></div>
</div>
</form>
<p id="hint" class="small text-body-secondary mb-1"></p>
<ul class="list-unstyled small mb-2" id="legend"></ul>
<div id="chart"></div>
<h3 class="h6 mt-4" id="valsTitle">{t['vals']}</h3>
<div class="table-responsive"><table class="table table-sm small" id="vals"></table></div>
<h3 class="h6 mt-4" id="allTitle">{t['allg']}</h3>
<div class="table-responsive"><table class="table table-sm table-hover small" id="all"></table></div>
<h3 class="h6 mt-4">{sub(t['codes_h'])}</h3>
<p class="small text-body-secondary mb-1">{sub(t['codes_p'])}</p>
<div class="table-responsive"><table class="table table-sm small" id="codes">
<thead><tr>{th}</tr></thead>
<tbody>
{coderows}
</tbody>
</table></div>
</section>

<h2 class="h6 mt-5">{t['limits']}</h2>
<ul class="small text-body-secondary">
{notes}
</ul>
<p class="small text-body-secondary">{t['stand']} {today} · heissa.de</p>
</main>
<script type="application/json" id="data">{blob}</script>
</body>
</html>
"""

if __name__ == "__main__":
    main()
