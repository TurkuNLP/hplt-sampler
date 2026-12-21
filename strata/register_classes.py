"""Strata plug-in: HPLT web-register classes, main+sub as one class.

Agreed 2026-12-21 (Veronika, Filip, Tuukka, Tuomas) for the register-stratified
multilingual sample. Per document, from the labels at or above the language's
threshold (the same thresholds and rule as Tuukka's hplt-stats counts):

    main + one of its own subregisters   -> "NA-ne"
    main alone                           -> "NA"      (the main's "other" class)
    an orphan subregister (ne, no NA)    -> "NA-ne"
    two main registers, or two subs      -> None      (hybrid, excluded)
    MT anywhere                          -> None      (machine translated, excluded)
    nothing above threshold              -> None

A plug-in module defines classifier(lang) -> fn(line: bytes) -> class or None.
`lang` is the HPLT language directory name, e.g. fin_Latn.
"""
import json

DEFAULT_THRESHOLD = 0.40
THRESHOLDS = {  # per-language tuned values (model card / CORE), as in Tuukka's config
    "eng": 0.40, "fin": 0.45, "fra": 0.45, "swe": 0.45, "tur": 0.45,
    "arb": 0.40, "ara": 0.40, "cat": 0.50, "spa": 0.65, "pes": 0.35, "fas": 0.35,
    "hin": 0.40, "ind": 0.30, "jpn": 0.35, "nor": 0.65, "nob": 0.65, "nno": 0.65,
    "por": 0.40, "urd": 0.35, "zho": 0.40, "cmn": 0.40,
}
MAIN = ("MT", "LY", "SP", "ID", "NA", "HI", "IN", "OP", "IP")
PARENT = {
    "it": "SP",
    "ne": "NA", "sr": "NA", "nb": "NA",
    "re": "HI",
    "en": "IN", "ra": "IN", "dtp": "IN", "fi": "IN", "lt": "IN",
    "rv": "OP", "ob": "OP", "rs": "OP", "av": "OP",
    "ds": "IP", "ed": "IP",
}
KEY = '"web-register":{'


def threshold(lang):
    return THRESHOLDS.get(lang.split("_")[0], DEFAULT_THRESHOLD)


def register_class(probs, thr):
    on = [k for k, v in probs.items() if v >= thr]
    if "MT" in on:
        return None
    mains = {k for k in on if k in PARENT.values() or k in MAIN}
    subs = [k for k in on if k in PARENT]
    if len(subs) > 1:
        return None
    if subs:
        parent = PARENT[subs[0]]
        if mains - {parent}:
            return None
        return parent + "-" + subs[0]
    if len(mains) == 1:
        return next(iter(mains))
    return None


def web_register(line):
    """The record's web-register probabilities, read from the raw line without parsing
    the rest (a key inside a JSON string would have its quotes escaped)."""
    i = line.find(KEY)
    if i < 0:
        return None
    j = line.find("}", i)
    return json.loads(line[i + len(KEY) - 1:j + 1])


def classifier(lang):
    thr = threshold(lang)

    def classify(line):
        probs = web_register(line)
        return register_class(probs, thr) if probs else None
    return classify
