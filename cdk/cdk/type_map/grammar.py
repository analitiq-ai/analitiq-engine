"""The Arrow family vocabulary and the parameter grammar of each family.

One table (:data:`ARROW_FAMILIES`) declares every family the engine publishes
and everything the engine knows about it: what may appear inside the
parentheses (which temporal units, which integer ranges, whether a timezone is
accepted), which conversion kind it belongs to, and which pyarrow factory
builds it and which ``pyarrow.types`` predicates recognise it. Every surface
derives its view from this table rather than restating the family names —
the pyarrow-backed parser (:mod:`cdk.type_map.arrow`), the conversion policy
(:mod:`cdk.type_map.conversions`), the string-only rule normalizer
(:mod:`cdk.type_map.rules`), the conformance probe set
(:mod:`cdk.conformance.roundtrip`), and the published
``arrow_type_grammar.json`` / ``conversion_matrix.json`` artifacts. A family
added here is therefore visible everywhere with no second edit.

The engine is the publisher of this vocabulary and the contract mirrors it,
never the other way round.

This module must stay importable without ``pyarrow``: the string-only
control-plane surface validates arrow_type strings through it (see the
thin-import tests), so the pyarrow bindings are declared by name and resolved
in :mod:`cdk.type_map.arrow`, which is the only module that imports pyarrow.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from re import Pattern
from typing import Any, Final, Literal
from zoneinfo import available_timezones

from .exceptions import InvalidTypeMapError

# Long canonical unit spelling -> the short code pyarrow factories take. Both
# spellings are accepted on input; the long form is the canonical one.
UNIT_LONG_TO_SHORT: Final[dict[str, str]] = {
    "SECOND": "s",
    "MILLISECOND": "ms",
    "MICROSECOND": "us",
    "NANOSECOND": "ns",
}

UNIT_SHORT_TO_LONG: Final[dict[str, str]] = {
    short: long for long, short in UNIT_LONG_TO_SHORT.items()
}

_ALL_UNITS: Final[tuple[str, ...]] = tuple(UNIT_LONG_TO_SHORT)


@dataclass(frozen=True, slots=True)
class UnitParam:
    """A temporal-unit parameter accepting long and short spellings.

    ``style`` picks the wrong-unit error wording: ``exactly_one`` for the
    single-parameter families (``Time32(SECOND)``), ``enum`` for Timestamp,
    whose unit is followed by the optional timezone.
    """

    name: str
    allowed: tuple[str, ...]
    style: Literal["exactly_one", "enum"] = "exactly_one"


@dataclass(frozen=True, slots=True)
class IntParam:
    """An integer parameter with an inclusive range.

    ``maximum`` of ``None`` means unbounded above unless ``bounded_by`` names
    an earlier parameter whose resolved value caps this one (scale <=
    precision).
    """

    name: str
    minimum: int
    maximum: int | None = None
    bounded_by: str | None = None


@dataclass(frozen=True, slots=True)
class TimezoneParam:
    """An optional timezone: the ``null`` sentinel, an IANA name, or ±HH:MM."""

    name: str = "tz"


GrammarParam = UnitParam | IntParam | TimezoneParam

# The conversion kinds families are grouped into. Families sharing a kind share
# a conversion policy (:mod:`cdk.type_map.conversions` reasons in kinds, never
# in family names), and width/precision/unit differences inside a kind (Int32
# vs Int64, Decimal128(10, 2) vs Decimal128(38, 9), Timestamp units) are
# settled by the runtime safe-cast rather than by separate matrix entries.
# Spelling a kind wrong is a type error here rather than a family that silently
# converts to nothing.
ConversionKind = Literal[
    "null",
    "bool",
    "int",
    "float",
    "string",
    "json",
    "binary",
    "date",
    "time",
    "timestamp",
    "duration",
    "decimal",
    "nested",
]


@dataclass(frozen=True, slots=True)
class ArrowFamily:
    """One family of the published arrow_type vocabulary.

    ``params`` declares what may appear inside the parentheses; an empty tuple
    means the family takes no parameters (and a parenthesised argument on it is
    rejected, not ignored). ``conversion_kind`` is the conversion group the
    family belongs to. ``builder`` and ``probes`` name pyarrow attributes
    rather than holding the callables, so this module stays importable
    without pyarrow:
    ``builder`` is the ``pyarrow`` factory the bound parameters are passed to
    positionally, and ``probes`` are the ``pyarrow.types`` predicates that
    recognise a live ``DataType`` as this family. ``sub_schema`` names the
    field key a structural family reads its shape from, and is ``None`` for
    every scalar family; a structural family has no ``builder`` because its
    shape comes from that sub-schema, never from parentheses.
    """

    conversion_kind: ConversionKind
    params: tuple[GrammarParam, ...] = ()
    builder: str | None = None
    probes: tuple[str, ...] = ()
    sub_schema: str | None = None


# The one vocabulary table. A family missing here is not part of the published
# arrow_type vocabulary.
ARROW_FAMILIES: Final[dict[str, ArrowFamily]] = {
    "Null": ArrowFamily("null", builder="null", probes=("is_null",)),
    "Boolean": ArrowFamily("bool", builder="bool_", probes=("is_boolean",)),
    "Int8": ArrowFamily("int", builder="int8", probes=("is_int8",)),
    "Int16": ArrowFamily("int", builder="int16", probes=("is_int16",)),
    "Int32": ArrowFamily("int", builder="int32", probes=("is_int32",)),
    "Int64": ArrowFamily("int", builder="int64", probes=("is_int64",)),
    "UInt8": ArrowFamily("int", builder="uint8", probes=("is_uint8",)),
    "UInt16": ArrowFamily("int", builder="uint16", probes=("is_uint16",)),
    "UInt32": ArrowFamily("int", builder="uint32", probes=("is_uint32",)),
    "UInt64": ArrowFamily("int", builder="uint64", probes=("is_uint64",)),
    "Float16": ArrowFamily("float", builder="float16", probes=("is_float16",)),
    "Float32": ArrowFamily("float", builder="float32", probes=("is_float32",)),
    "Float64": ArrowFamily("float", builder="float64", probes=("is_float64",)),
    "Utf8": ArrowFamily("string", builder="string", probes=("is_string",)),
    "LargeUtf8": ArrowFamily(
        "string", builder="large_string", probes=("is_large_string",)
    ),
    # Opaque JSON blob — shape not declared. Carried over the wire as a
    # JSON-encoded string; destinations json.loads it back to a dict/list at
    # the write boundary. It has no probe because a live Json column *is* a
    # large_string, which classifies as LargeUtf8: the family exists so a
    # declared arrow_type="Json" parses and so the published grid can say it
    # cannot be retyped, never as the answer to "what family is this batch
    # column?".
    "Json": ArrowFamily("json", builder="large_string"),
    "Binary": ArrowFamily("binary", builder="binary", probes=("is_binary",)),
    "LargeBinary": ArrowFamily(
        "binary", builder="large_binary", probes=("is_large_binary",)
    ),
    "Date32": ArrowFamily("date", builder="date32", probes=("is_date32",)),
    "Date64": ArrowFamily("date", builder="date64", probes=("is_date64",)),
    "Time32": ArrowFamily(
        "time",
        params=(UnitParam("unit", ("SECOND", "MILLISECOND")),),
        builder="time32",
        probes=("is_time32",),
    ),
    "Time64": ArrowFamily(
        "time",
        params=(UnitParam("unit", ("MICROSECOND", "NANOSECOND")),),
        builder="time64",
        probes=("is_time64",),
    ),
    "Duration": ArrowFamily(
        "duration",
        params=(UnitParam("unit", _ALL_UNITS),),
        builder="duration",
        probes=("is_duration",),
    ),
    "Timestamp": ArrowFamily(
        "timestamp",
        params=(UnitParam("unit", _ALL_UNITS, style="enum"), TimezoneParam()),
        builder="timestamp",
        probes=("is_timestamp",),
    ),
    "Decimal128": ArrowFamily(
        "decimal",
        params=(
            IntParam("precision", 1, 38),
            IntParam("scale", 0, bounded_by="precision"),
        ),
        builder="decimal128",
        probes=("is_decimal128",),
    ),
    "Decimal256": ArrowFamily(
        "decimal",
        params=(
            IntParam("precision", 1, 76),
            IntParam("scale", 0, bounded_by="precision"),
        ),
        builder="decimal256",
        probes=("is_decimal256",),
    ),
    "FixedSizeBinary": ArrowFamily(
        "binary",
        # Arrow's byte_width is an int32; a larger value overflows
        # ``pa.binary(width)`` with a bare OverflowError at schema build time
        # instead of failing as InvalidTypeMapError here (#548).
        params=(IntParam("byte_width", 1, 2_147_483_647),),
        builder="binary",
        probes=("is_fixed_size_binary",),
    ),
    # Nested-type markers: recognized vocabulary, but their shape comes from
    # the named sub-schema key, never from parentheses. Arrow's large_list is
    # the same declared shape as list, so both probe back to the one List
    # family the contract emits.
    "Object": ArrowFamily("nested", probes=("is_struct",), sub_schema="properties"),
    "List": ArrowFamily(
        "nested", probes=("is_list", "is_large_list"), sub_schema="items"
    ),
}

# The published grammar's own version, carried inside the artifact so any
# consumer -- an installed wheel, a downloaded object, a conformance run --
# can state which vocabulary it holds without asking the publisher.
#
# Bump it in the same commit as any change to what build_arrow_type_grammar()
# emits, across both axes: the vocabulary (a family, a unit, a range) and the
# document's own shape (a top-level key). Minor for anything purely additive,
# major when an existing declaration narrows, moves, or changes meaning. There
# is no patch tier -- a consumer either reads the same declarations or it does
# not. The publisher reads this version rather than assigning one, and refuses
# to republish changed content under an already-published version, so an
# unbumped change fails the sync run instead of overwriting an immutable
# object.
GRAMMAR_VERSION: Final[str] = "2.0.0"

# Timestamp(unit, null) is the explicit timezone-naive spelling.
NULL_TZ_SENTINEL: Final[str] = "null"

# Published verbatim in the artifact so consumers can enforce the exact same
# offset bounds instead of hand-writing an approximation.
FIXED_OFFSET_PATTERN: Final[str] = r"[+-](?:[01][0-9]|2[0-3]):[0-5][0-9]"

_FIXED_OFFSET_RE: Final[Pattern[str]] = re.compile(FIXED_OFFSET_PATTERN)

_PLAIN_INT_RE: Final[Pattern[str]] = re.compile(r"-?(?:0|[1-9][0-9]*)")

# Keys available_timezones() can report that the contract must not accept:
# Factory is in the tz database but not castable by Arrow's tzdb, and
# localtime (present when a host exposes /usr/share/zoneinfo/localtime as a
# TZif file) resolves through the host's local zone, so the same schema would
# mean different things on different runtimes.
_EXCLUDED_ZONE_KEYS: Final[frozenset[str]] = frozenset({"Factory", "localtime"})


@lru_cache(maxsize=1)
def _iana_zones() -> frozenset[str]:
    """Case-sensitive IANA key set, computed once.

    A membership check rather than a ``ZoneInfo(raw)`` construction probe: the
    probe opens ``TZPATH/<key>`` directly, so a continent-only typo
    (``America``) raises ``IsADirectoryError`` and a case-insensitive
    filesystem (macOS) accepts ``utc`` that the Linux runtime rejects. The key
    set has neither problem and behaves identically on every platform.
    """
    return frozenset(available_timezones()) - _EXCLUDED_ZONE_KEYS


def resolve_timezone(raw: str) -> str | None:
    """Validate a Timestamp timezone argument at author time.

    Returns ``None`` for the ``null`` sentinel and the value itself when it is
    a valid IANA zone name or a ``+HH:MM``/``-HH:MM`` fixed offset. Anything
    else raises :class:`InvalidTypeMapError` here, instead of surviving to a
    cast failure deep inside a running pipeline.
    """
    if raw == NULL_TZ_SENTINEL:
        return None
    if _FIXED_OFFSET_RE.fullmatch(raw):
        return raw
    if raw not in _iana_zones():
        raise InvalidTypeMapError(
            f"Timestamp timezone {raw!r} is not a known IANA zone name, a "
            f"+HH:MM/-HH:MM fixed offset, or the null sentinel"
        )
    return raw


def bind_parameters(
    family: str, args: tuple[str, ...], *, has_parens: bool = False
) -> dict[str, Any]:
    """Validate *args* against *family*'s grammar and resolve each value.

    Units resolve to their long canonical spelling, integers to ``int``, and
    an absent or ``null`` timezone to ``None``. Every violation — wrong arity,
    unknown unit, out-of-range integer, invalid timezone — raises
    :class:`InvalidTypeMapError`, as does an empty parenthesis pair on a
    parameterless family when the caller signals ``has_parens`` (``Int64()``
    is an author-time mistake, and every other surface treats it as a distinct
    string from ``Int64``). The family must exist in
    :data:`ARROW_FAMILIES`; callers gate unknown families first, where the
    original input string is available for the error message.
    """
    params = ARROW_FAMILIES[family].params
    if has_parens and not args and not params:
        raise InvalidTypeMapError(f"{family} takes no parameters; got ()")
    required = sum(1 for p in params if not isinstance(p, TimezoneParam))
    if not required <= len(args) <= len(params):
        raise _arity_error(family, params, args)
    values: dict[str, Any] = {}
    for spec, raw in zip(params, args):
        if not raw:
            raise InvalidTypeMapError(
                f"{family} has an empty parameter where {spec.name} was expected"
            )
        values[spec.name] = _resolve(family, spec, raw, values)
    for spec in params[len(args) :]:
        values[spec.name] = None
    return values


def _arity_error(
    family: str, params: tuple[GrammarParam, ...], args: tuple[str, ...]
) -> InvalidTypeMapError:
    if not params:
        return InvalidTypeMapError(f"{family} takes no parameters; got {args}")
    if len(params) == 1 and isinstance(params[0], UnitParam):
        return InvalidTypeMapError(
            f"{family}{args} requires exactly one unit from "
            f"{_unit_spellings(params[0])}"
        )
    if not args and isinstance(params[0], UnitParam):
        return InvalidTypeMapError(
            f"{family} requires at least a unit (e.g. {family}(MICROSECOND))"
        )
    names = ", ".join(p.name for p in params)
    return InvalidTypeMapError(f"{family} requires ({names}); got {args}")


def _unit_spellings(spec: UnitParam) -> tuple[str, ...]:
    """Every accepted spelling for *spec*: long forms plus their short codes."""
    return spec.allowed + tuple(UNIT_LONG_TO_SHORT[long] for long in spec.allowed)


def _resolve(
    family: str, spec: GrammarParam, raw: str, resolved: dict[str, Any]
) -> Any:
    if isinstance(spec, UnitParam):
        long = UNIT_SHORT_TO_LONG.get(raw, raw)
        if long not in spec.allowed:
            if spec.style == "enum":
                raise InvalidTypeMapError(
                    f"{family} unit must be one of {'/'.join(_ALL_UNITS)}, "
                    f"got {raw!r}"
                )
            raise InvalidTypeMapError(
                f"{family}({raw}) requires exactly one unit from "
                f"{_unit_spellings(spec)}"
            )
        return long
    if isinstance(spec, IntParam):
        # Strictly plain ASCII decimal, no leading zeros: Python's int() also
        # accepts "+38", "3_8", unicode digits, and "038" — spellings the
        # published grammar does not license and other surfaces (write-rule
        # regexes, non-Python consumers) treat differently. A minus sign is
        # admitted so a negative value fails as out-of-range, not as a typo.
        if not _PLAIN_INT_RE.fullmatch(raw):
            raise InvalidTypeMapError(
                f"{family}({raw}) {spec.name} is not an integer in plain "
                f"decimal form"
            )
        try:
            value = int(raw)
        except ValueError as err:
            # The regex admits arbitrarily long digit strings, but int()
            # refuses conversions past sys.int_info.default_max_str_digits;
            # keep that inside the grammar's typed error contract.
            raise InvalidTypeMapError(
                f"{family} {spec.name} is out of range "
                f"(value has {len(raw.lstrip('-'))} digits)"
            ) from err
        maximum = spec.maximum
        cap_label = str(maximum) if maximum is not None else None
        if spec.bounded_by is not None:
            maximum = resolved[spec.bounded_by]
            cap_label = f"{spec.bounded_by} ({maximum})"
        if value < spec.minimum or (maximum is not None and value > maximum):
            bound = (
                f"between {spec.minimum} and {cap_label}"
                if cap_label is not None
                else f">= {spec.minimum}"
            )
            raise InvalidTypeMapError(
                f"{family} {spec.name} must be {bound}, got {value}"
            )
        return value
    return resolve_timezone(raw)


def unit_families() -> dict[str, frozenset[str]]:
    """Return the allowed long-form units per unit-parameterized family.

    The string-only rule normalizer derives its per-family unit checks from
    this, so it can never disagree with the parser's grammar.
    """
    return {
        family: frozenset(param.allowed)
        for family, spec in ARROW_FAMILIES.items()
        for param in spec.params
        if isinstance(param, UnitParam)
    }


def _param_to_json(spec: GrammarParam) -> dict[str, Any]:
    if isinstance(spec, UnitParam):
        return {
            "name": spec.name,
            "kind": "unit",
            "allowed": list(spec.allowed),
            "accepted_short_forms": {
                UNIT_LONG_TO_SHORT[long]: long for long in spec.allowed
            },
        }
    if isinstance(spec, IntParam):
        return {
            "name": spec.name,
            "kind": "int",
            "min": spec.minimum,
            "max": spec.bounded_by if spec.bounded_by is not None else spec.maximum,
        }
    return {
        "name": spec.name,
        "kind": "timezone",
        "optional": True,
        "null_sentinel": NULL_TZ_SENTINEL,
        "accepted_forms": [
            "IANA zone name",
            "+HH:MM or -HH:MM fixed offset",
        ],
        # The exact bounds the engine enforces, so a consumer validates
        # offsets identically instead of hand-approximating the range.
        "fixed_offset_pattern": FIXED_OFFSET_PATTERN,
    }


def build_arrow_type_grammar() -> dict[str, Any]:
    """Materialise the published grammar document.

    :data:`ARROW_FAMILIES` is the single source of truth; this flattens it
    into the serialisable document consumers read instead of hand-writing
    their own patterns. Scalar families carry ``params``; the structural
    markers carry the sub-schema key their shape comes from. The document
    states its own version in a top-level ``version`` field, filled from
    :data:`GRAMMAR_VERSION`, so a consumer holding the bytes can name the
    vocabulary it got.
    """
    families: dict[str, Any] = {
        family: (
            {"structural": spec.sub_schema}
            if spec.sub_schema is not None
            else {"params": [_param_to_json(param) for param in spec.params]}
        )
        for family, spec in ARROW_FAMILIES.items()
    }
    return {"version": GRAMMAR_VERSION, "families": families}


# The published artifact, committed beside this module. Generated from
# build_arrow_type_grammar(); the conformance test fails if the two drift.
# Regenerate with:  ARROW_TYPE_GRAMMAR_PATH.write_text(render_arrow_type_grammar())
ARROW_TYPE_GRAMMAR_PATH: Final[Path] = Path(__file__).with_name(
    "arrow_type_grammar.json"
)


def render_arrow_type_grammar() -> str:
    """Canonical serialisation of the grammar, matching the committed artifact."""
    return json.dumps(build_arrow_type_grammar(), indent=2, sort_keys=True) + "\n"


def load_published_grammar() -> dict[str, Any]:
    """Return the committed, published grammar document."""
    document: dict[str, Any] = json.loads(ARROW_TYPE_GRAMMAR_PATH.read_text())
    return document
