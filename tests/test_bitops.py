import importlib.util
import os
import sys

import pytest

from pybufrkit.bitops import (BITOPS_IMPL_BITSTRING,
                              BITOPS_IMPL_PYTHON,
                              get_bit_reader,
                              get_bit_writer)
from pybufrkit.decoder import Decoder
from pybufrkit.encoder import Encoder
from pybufrkit.errors import BitReadError, PyBufrKitError

DATA_DIR = os.path.join(os.path.dirname(__file__), 'data')

HAS_BITSTRING = importlib.util.find_spec('bitstring') is not None

IMPLS = [
    BITOPS_IMPL_PYTHON,
    pytest.param(BITOPS_IMPL_BITSTRING,
                 marks=pytest.mark.skipif(not HAS_BITSTRING, reason='bitstring is not installed')),
]


def write_samples(w):
    w.write_uint(5, 3)
    w.write_uint(0xABC, 12)
    w.write_uint(0xDEADBEEF, 32)
    w.write_uint(1, 1)
    w.write_uint(2 ** 70 + 12345, 72)
    w.write_int(-37, 9)
    w.write_int(21, 8)
    w.write_bool(True)
    w.write_bool(False)
    w.write_bin('10110')
    w.write_bytes(b'ab', 2)
    w.write_bytes('xyzzy', 3)
    w.write_bytes(b'q', 3)
    w.skip(5)
    w.write_uint(7, 8)
    w.write_bin('000')


@pytest.fixture(params=IMPLS)
def impl(request):
    return request.param


def test_round_trip(impl):
    w = get_bit_writer(impl)
    write_samples(w)
    assert w.get_pos() == 3 + 12 + 32 + 1 + 72 + 9 + 8 + 1 + 1 + 5 + 16 + 24 + 24 + 5 + 8 + 3

    r = get_bit_reader(w.to_bytes(), impl)
    assert r.read_uint(3) == 5
    assert r.read_uint(12) == 0xABC
    assert r.read_uint(32) == 0xDEADBEEF
    assert r.read_uint(1) == 1
    assert r.read_uint(72) == 2 ** 70 + 12345
    assert r.read_int(9) == -37
    assert r.read_int(8) == 21
    assert r.read_bool() is True
    assert r.read_bool() is False
    assert r.read_bin(5) == '10110'
    assert r.read_bytes(2) == b'ab'
    assert r.read_bytes(3) == b'xyz'
    assert r.read_bytes(3) == b'q  '
    assert r.read_uint(5) == 0
    assert r.read_uint(8) == 7
    assert r.read_bin(3) == '000'
    assert r.get_pos() == 3 + 12 + 32 + 1 + 72 + 9 + 8 + 1 + 1 + 5 + 16 + 24 + 24 + 5 + 8 + 3


def test_generic_read_write(impl):
    w = get_bit_writer(impl)
    w.write(9, 'uint', 6)
    w.write(b'hi', 'bytes', 16)
    w.write(True, 'bool', 1)
    w.write('0110', 'bin', 4)
    w.write_bin('00000')  # pad to whole bytes
    r = get_bit_reader(w.to_bytes(), impl)
    assert r.read('uint', 6) == 9
    assert r.read('bytes', 16) == b'hi'
    assert r.read('bool', 1) is True
    assert r.read('bin', 4) == '0110'


@pytest.mark.parametrize('bitpos, nbits', [(0, 24), (8, 24), (3, 5), (5, 7), (16, 24)])
# bitstring < 5 only supports bit widths below 8 and exactly 24, which is all the encoder needs
def test_set_uint(impl, bitpos, nbits):
    w = get_bit_writer(impl)
    w.write_uint(0, 20)
    w.write_uint(0xFFFFFF, 24)
    w.write_uint(0, 4)
    pos = w.get_pos()
    value = (1 << nbits) - 2
    w.set_uint(value, nbits, bitpos)
    assert w.get_pos() == pos
    r = get_bit_reader(w.to_bytes(), impl)
    before = r.read_uint(bitpos) if bitpos else 0
    assert r.read_uint(nbits) == value
    # bits around the patched range are untouched
    r = get_bit_reader(w.to_bytes(), impl)
    expected = get_bit_writer(impl)
    expected.write_uint(0, 20)
    expected.write_uint(0xFFFFFF, 24)
    expected.write_uint(0, 4)
    expected_bytes = expected.to_bytes()
    full = int.from_bytes(w.to_bytes(), 'big')
    orig = int.from_bytes(expected_bytes, 'big')
    total = len(expected_bytes) * 8
    mask = ((1 << nbits) - 1) << (total - bitpos - nbits)
    assert (full & ~mask) == (orig & ~mask)
    assert before == (orig >> (total - bitpos))


def test_read_past_end(impl):
    r = get_bit_reader(b'\x01\x02', impl)
    assert r.read_uint(12) == 0x010
    with pytest.raises(BitReadError):
        r.read_uint(5)


def test_read_uint_or_none(impl):
    r = get_bit_reader(b'\xff\x0f', impl)
    assert r.read_uint_or_none(8) is None
    assert r.read_uint_or_none(8) == 15
    assert get_bit_reader(b'\x80', impl).read_uint_or_none(1) == 1


@pytest.mark.skipif(not HAS_BITSTRING, reason='bitstring is not installed')
def test_implementations_agree():
    py, bs = get_bit_writer(BITOPS_IMPL_PYTHON), get_bit_writer(BITOPS_IMPL_BITSTRING)
    write_samples(py)
    write_samples(bs)
    assert py.to_bytes() == bs.to_bytes()


def test_bitstring_missing(monkeypatch):
    monkeypatch.setitem(sys.modules, 'bitstring', None)
    with pytest.raises(PyBufrKitError, match='not installed'):
        get_bit_reader(b'\x00', BITOPS_IMPL_BITSTRING)
    with pytest.raises(PyBufrKitError, match='not installed'):
        get_bit_writer(BITOPS_IMPL_BITSTRING)
    # the pure python implementation does not need it
    assert get_bit_reader(b'\x05', BITOPS_IMPL_PYTHON).read_uint(8) == 5


def test_unknown_impl():
    with pytest.raises(PyBufrKitError, match='Unknown'):
        get_bit_writer('nope')


STUBS = ['IUSK73_AMMC_182300', '207003', 'amv2_87', 'b005_89', 'profiler_european', 'jaso_214', 'uegabe',
         'asr3_190', 'b002_95', 'g2nd_208', 'ISMD01_OKPR']


@pytest.mark.parametrize('stub', STUBS)
def test_python_impl_encode_decode(stub):
    with open(os.path.join(DATA_DIR, stub + '.json')) as ins:
        json_string = ins.read()
    encoded = Encoder().process(json_string, bitops_impl=BITOPS_IMPL_PYTHON)
    decoded = Decoder().process(encoded.serialized_bytes, bitops_impl=BITOPS_IMPL_PYTHON)
    assert (encoded.template_data.value.decoded_values_all_subsets ==
            decoded.template_data.value.decoded_values_all_subsets) or \
        _same_values(encoded, decoded)

    if HAS_BITSTRING:
        encoded_bs = Encoder().process(json_string, bitops_impl=BITOPS_IMPL_BITSTRING)
        assert encoded.serialized_bytes == encoded_bs.serialized_bytes
        decoded_bs = Decoder().process(encoded.serialized_bytes, bitops_impl=BITOPS_IMPL_BITSTRING)
        assert (decoded.template_data.value.decoded_values_all_subsets ==
                decoded_bs.template_data.value.decoded_values_all_subsets)


def _same_values(encoded, decoded):
    # JSON strings are text while decoded strings are bytes
    def norm(v):
        return v.encode('latin-1') if isinstance(v, str) else v
    a = [[norm(v) for v in subset] for subset in encoded.template_data.value.decoded_values_all_subsets]
    b = decoded.template_data.value.decoded_values_all_subsets
    return a == b
