"""Wire values, typed business refusals, and deterministic evidence encoding."""
import hashlib
import json


class Refusal(Exception):
    def __init__(self, status, **details):
        self.result = {'status': status, **details}
        super().__init__(status)


def require(condition, status, **details):
    if not condition:
        raise Refusal(status, **details)


def encode(value):
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(',', ':'),
                      allow_nan=False)


def digest(value):
    return hashlib.sha256(encode(value).encode('ascii')).hexdigest()


def identifier(value, field):
    require(type(value) is str and 0 < len(value) <= 100 and value.isascii()
            and all(ch.isalnum() or ch in '-_.' for ch in value),
            'invalid_identifier', field=field)
    return value


def integer(value, field, low=0, high=2**53-1):
    require(type(value) is int and low <= value <= high,
            'invalid_integer', field=field, lower=low, upper=high)
    return value


def text(value, field, limit=1024):
    require(type(value) is str and len(value) <= limit, 'invalid_text', field=field)
    return value


def fields(document, *expected):
    require(type(document) is dict and set(document) == set(expected),
            'invalid_fields', expected=sorted(expected))


def array(value, field, limit=100_000):
    require(type(value) is list and len(value) <= limit, 'invalid_array', field=field)
    return value
