"""Label normalization utilities shared by the processing steps."""

import re
import unicodedata


def normalize_label(s: str) -> str:
    """Normalize a place name for fuzzy comparison.

    Lowercases the string, strips the accents (NFD decomposition), replaces
    hyphens, apostrophes, ampersands, semicolons and other punctuation with
    spaces, then collapses consecutive spaces.

    Unlike the normalizers used by the postal-code matching (steps 04-05),
    stopwords ("les", "de", ...) are kept and the whole name is preserved:
    this variant compares whole names, e.g. the ``name`` tag of an OSM
    boundary relation against a COG label.
    """
    s = s.lower().replace("œ", "oe")
    s = unicodedata.normalize("NFD", s)
    s = "".join(c for c in s if unicodedata.category(c) != "Mn")
    s = s.replace("-", " ").replace("'", " ").replace("&", " ").replace(";", " ")
    s = re.sub(r"[^a-z0-9 ]", "", s)
    return re.sub(r" +", " ", s).strip()