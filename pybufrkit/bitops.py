"""
pybufrkit.bitops
~~~~~~~~~~~~~~~~

"""
from __future__ import absolute_import
from __future__ import print_function

import abc
import six

from pybufrkit.constants import (NBITS_PER_BYTE,
                                 NUMERIC_MISSING_VALUES)
from pybufrkit.errors import BitReadError, PyBufrKitError

BITOPS_IMPL_BITSTRING = 'bitstring'
BITOPS_IMPL_PYTHON = 'python'
BITOPS_IMPLS = (BITOPS_IMPL_BITSTRING, BITOPS_IMPL_PYTHON)


class BitReader(object):
    @abc.abstractmethod
    def get_pos(self):
        """Retrieve the bit position for next read"""

    def read(self, data_type, nbits):
        """Read nbits for value of given type"""
        func = getattr(self, 'read_' + data_type)
        if data_type == 'bytes':
            return func(nbits // NBITS_PER_BYTE)
        elif data_type == 'bool':
            return func()
        else:
            return func(nbits)

    @abc.abstractmethod
    def read_bytes(self, nbytes):
        """Read number of bytes for value of bytes type"""

    @abc.abstractmethod
    def read_uint(self, nbits):
        """Read number of bites for value of unsigned integer"""

    @abc.abstractmethod
    def read_bool(self):
        """Read one bit for value of boolean"""

    @abc.abstractmethod
    def read_bin(self, nbits):
        """Read number of bits as bytes representation of binary number"""

    @abc.abstractmethod
    def read_int(self, nbits):
        """Read number of bits as integer"""

    def read_uint_or_none(self, nbits):
        value = self.read_uint(nbits)
        if nbits > 1 and value == NUMERIC_MISSING_VALUES[nbits]:
            value = None
        return value


class BitWriter(object):
    @abc.abstractmethod
    def get_pos(self):
        """Retrieve the bit position for next write"""

    @abc.abstractmethod
    def to_bytes(self):
        """dump all content to bytes type"""

    @abc.abstractmethod
    def skip(self, nbits):
        """Skip ahead for the given number of nbits"""

    def write(self, value, data_type, nbits):
        """Write given number of bits for the value of given data type"""
        func = getattr(self, 'write_' + data_type)
        if data_type == 'bytes':
            return func(value, nbits // NBITS_PER_BYTE)
        elif data_type in ('bool', 'bin'):
            return func(value)
        else:
            return func(value, nbits)

    @abc.abstractmethod
    def write_bytes(self, value, nbytes=None):
        """Write given number of bits value of bytes type. If nbytes is none,
        use the length of the given bytes value"""

    @abc.abstractmethod
    def write_uint(self, value, nbits):
        """Write given number of bits value of unsigned integer type"""

    @abc.abstractmethod
    def write_int(self, value, nbits):
        """Write given number of bits for value of signed integer"""

    @abc.abstractmethod
    def write_bool(self, value):
        """Write one bit for value of boolean type"""

    @abc.abstractmethod
    def write_bin(self, value):
        """
        Write a binary number represented by the given value. The length
        is determined by the value.
        """

    @abc.abstractmethod
    def set_uint(self, value, nbits, bitpos):
        """
        Set an unsigned integer value of given number of bits at the bit position
        and replace the old value.
        """


class BitStringBitReader(BitReader):
    """
    A BitReader implementation using the bitstring module (versions before 5).

    :param bit_stream bitstring.BitStream: Bit stream created from the input string
    """

    def __init__(self, s):
        import bitstring
        self.bit_stream = bitstring.BitStream(bytes=s)
        self.bitstring_Error = bitstring.Error

    def get_pos(self):
        return self.bit_stream.pos

    def _bit_stream_read(self, fmt_string):
        """
        This wrapper method is mainly used to wrap the bitstring error type as a
        PyBufrkitError type.

        :param str fmt_string: The format string used to read the bits
        :return: Value of requested type.
        """
        try:
            return self.bit_stream.read(fmt_string)
        except self.bitstring_Error as e:
            raise BitReadError(e.msg)

    def read_bytes(self, nbytes):
        return self._bit_stream_read('bytes:{}'.format(nbytes))

    def read_uint(self, nbits):
        fmt_string = ('uintbe:{}' if nbits % NBITS_PER_BYTE == 0 else 'uint:{}').format(nbits)
        return self._bit_stream_read(fmt_string)

    def read_bool(self):
        return self._bit_stream_read('bool')

    def read_bin(self, nbits):
        return self._bit_stream_read('bin:{}'.format(nbits))

    def read_int(self, nbits):
        return (-1 if self.read_bool() else 1) * self.read_uint(nbits - 1)


class BitStringBitWriter(BitWriter):
    """
    A BitWriter implementation using the bitstring module (versions before 5).
    """

    def __init__(self):
        import bitstring
        self.bit_stream = bitstring.BitStream()

    def get_pos(self):
        return self.bit_stream.len

    def to_bytes(self):
        return self.bit_stream.bytes

    def skip(self, nbits):
        self.bit_stream += ('uintbe:{}={}' if nbits % NBITS_PER_BYTE == 0 else
                            'uint:{}={}').format(nbits, 0)

    def write_bytes(self, value, nbytes=None):
        import bitstring
        # TODO: strings are utf-8 from json reading
        if isinstance(value, six.text_type):
            value = value.encode('latin-1')

        value_len = len(value)

        # Ensure the string is under the required data width
        if nbytes is None:
            nbytes = value_len
        else:
            if value_len > nbytes:
                value = value[:nbytes]
            elif value_len < nbytes:
                value += b' ' * (nbytes - value_len)

        # Cannot use string format shortcut, i.e. 'bytes:{}={}' due to the
        # automatic whitespace trimming by bitstring.
        self.bit_stream += bitstring.Bits(bytes=value)
        return value

    def write_uint(self, value, nbits):
        value = int(value)
        self.bit_stream += ('uintbe:{}={}' if nbits % NBITS_PER_BYTE == 0 else
                            'uint:{}={}').format(nbits, value)
        return value

    def write_int(self, value, nbits):
        value = int(value)
        self.write_bool(value < 0)
        self.write_uint(abs(value), nbits - 1)
        return value

    def write_bool(self, value):
        self.bit_stream += 'bool={}'.format(value)
        return value

    def write_bin(self, value):
        nbits = len(value)
        self.bit_stream += 'bin:{}={}'.format(nbits, value)
        return value

    def set_uint(self, value, nbits, bitpos):
        import bitstring
        if nbits // NBITS_PER_BYTE == 0:
            bins = bitstring.Bits(uint=value, length=nbits)
        else:
            bins = bitstring.Bits(uintbe=value, length=24)
        self.bit_stream[bitpos: bitpos + nbits] = bins


class BitString5BitReader(BitReader):
    """
    A BitReader implementation using the bitstring module version 5 and later,
    which replaced BitStream with Reader.
    """

    def __init__(self, s):
        import bitstring
        self.reader = bitstring.Reader(bitstring.Bits.from_bytes(s))
        self.bitstring_ReadError = bitstring.ReadError

    def get_pos(self):
        return self.reader.pos

    def _read_value(self, fmt_string):
        try:
            return self.reader.read_value(fmt_string)
        except self.bitstring_ReadError as e:
            raise BitReadError(str(e))

    def read_bytes(self, nbytes):
        return self._read_value('bytes{}'.format(nbytes))

    def read_uint(self, nbits):
        return self._read_value('u{}'.format(nbits))

    def read_bool(self):
        return self._read_value('bool')

    def read_bin(self, nbits):
        return self._read_value('bin{}'.format(nbits))

    def read_int(self, nbits):
        return (-1 if self.read_bool() else 1) * self.read_uint(nbits - 1)


class BitString5BitWriter(BitWriter):
    """
    A BitWriter implementation using the bitstring module version 5 and later.
    """

    def __init__(self):
        import bitstring
        self.bitstring = bitstring
        self.bits = bitstring.BitArray()

    def get_pos(self):
        return len(self.bits)

    def to_bytes(self):
        return self.bits.to_bytes()

    def skip(self, nbits):
        self.bits += 'u{}=0'.format(nbits)

    def write_bytes(self, value, nbytes=None):
        value = _fit_bytes(value, nbytes)
        self.bits += self.bitstring.Bits.from_bytes(value)
        return value

    def write_uint(self, value, nbits):
        value = int(value)
        self.bits += 'u{}={}'.format(nbits, value)
        return value

    def write_int(self, value, nbits):
        value = int(value)
        self.write_bool(value < 0)
        self.write_uint(abs(value), nbits - 1)
        return value

    def write_bool(self, value):
        self.bits += 'bool={}'.format(value)
        return value

    def write_bin(self, value):
        self.bits += 'bin{}={}'.format(len(value), value)
        return value

    def set_uint(self, value, nbits, bitpos):
        self.bits[bitpos: bitpos + nbits] = self.bitstring.Bits(u=value, length=nbits)


def _fit_bytes(value, nbytes=None):
    """
    Convert value to bytes and truncate or pad (with spaces) it to nbytes.
    If nbytes is None, the length of the value is kept.
    """
    # TODO: strings are utf-8 from json reading
    if isinstance(value, six.text_type):
        value = value.encode('latin-1')
    if nbytes is not None:
        if len(value) > nbytes:
            value = value[:nbytes]
        elif len(value) < nbytes:
            value += b' ' * (nbytes - len(value))
    return value


class PythonBitReader(BitReader):
    """
    A BitReader implementation using only the Python standard library.
    """

    def __init__(self, s):
        self.data = bytes(s)
        self.nbits_total = len(self.data) * NBITS_PER_BYTE
        self.pos = 0

    def get_pos(self):
        return self.pos

    def read_uint(self, nbits):
        if nbits <= 0:
            return 0
        end = self.pos + nbits
        if end > self.nbits_total:
            raise BitReadError(
                'Cannot read {} bits at bit position {} of {}'.format(nbits, self.pos, self.nbits_total))
        first_byte, last_byte = self.pos // NBITS_PER_BYTE, (end + NBITS_PER_BYTE - 1) // NBITS_PER_BYTE
        chunk = int.from_bytes(self.data[first_byte:last_byte], 'big')
        nbits_trailing = last_byte * NBITS_PER_BYTE - end
        self.pos = end
        return (chunk >> nbits_trailing) & ((1 << nbits) - 1)

    def read_bytes(self, nbytes):
        if nbytes <= 0:
            return b''
        return self.read_uint(nbytes * NBITS_PER_BYTE).to_bytes(nbytes, 'big')

    def read_bool(self):
        return bool(self.read_uint(1))

    def read_bin(self, nbits):
        if nbits <= 0:
            return ''
        return format(self.read_uint(nbits), '0{}b'.format(nbits))

    def read_int(self, nbits):
        return (-1 if self.read_bool() else 1) * self.read_uint(nbits - 1)


class PythonBitWriter(BitWriter):
    """
    A BitWriter implementation using only the Python standard library.

    Complete bytes are kept in a bytearray. Bits that do not yet fill a byte
    are held in a small integer accumulator.
    """

    def __init__(self):
        self.buffer = bytearray()
        self.acc = 0  # pending bits, always fewer than 8
        self.acc_nbits = 0

    def get_pos(self):
        return len(self.buffer) * NBITS_PER_BYTE + self.acc_nbits

    def to_bytes(self):
        if self.acc_nbits == 0:
            return bytes(self.buffer)
        return bytes(self.buffer) + bytes([self.acc << (NBITS_PER_BYTE - self.acc_nbits)])

    def _append(self, value, nbits):
        if nbits <= 0:
            return
        acc = (self.acc << nbits) | value
        acc_nbits = self.acc_nbits + nbits
        nbytes, self.acc_nbits = divmod(acc_nbits, NBITS_PER_BYTE)
        self.acc = acc & ((1 << self.acc_nbits) - 1)
        if nbytes:
            self.buffer += (acc >> self.acc_nbits).to_bytes(nbytes, 'big')

    def skip(self, nbits):
        self._append(0, nbits)

    def write_bytes(self, value, nbytes=None):
        value = _fit_bytes(value, nbytes)
        if value:
            self._append(int.from_bytes(value, 'big'), len(value) * NBITS_PER_BYTE)
        return value

    def write_uint(self, value, nbits):
        value = int(value)
        if value < 0 or value >> nbits:
            raise ValueError('Value {} does not fit in {} bits as unsigned integer'.format(value, nbits))
        self._append(value, nbits)
        return value

    def write_int(self, value, nbits):
        value = int(value)
        self.write_bool(value < 0)
        self.write_uint(abs(value), nbits - 1)
        return value

    def write_bool(self, value):
        self._append(1 if value else 0, 1)
        return value

    def write_bin(self, value):
        if value:
            self._append(int(value, 2), len(value))
        return value

    def set_uint(self, value, nbits, bitpos):
        value = int(value)
        end = bitpos + nbits
        if value < 0 or value >> nbits:
            raise ValueError('Value {} does not fit in {} bits as unsigned integer'.format(value, nbits))
        if end > self.get_pos():
            raise ValueError('Cannot set bits {}:{} beyond the written {} bits'.format(
                bitpos, end, self.get_pos()))
        # Complete the buffer so the range can be patched uniformly.
        data = bytearray(self.to_bytes())
        first_byte, last_byte = bitpos // NBITS_PER_BYTE, (end + NBITS_PER_BYTE - 1) // NBITS_PER_BYTE
        nbits_trailing = last_byte * NBITS_PER_BYTE - end
        chunk = int.from_bytes(data[first_byte:last_byte], 'big')
        mask = ((1 << nbits) - 1) << nbits_trailing
        chunk = (chunk & ~mask) | (value << nbits_trailing)
        data[first_byte:last_byte] = chunk.to_bytes(last_byte - first_byte, 'big')
        # Split back into the finished bytes and the pending bits.
        if self.acc_nbits:
            self.buffer = data[:-1]
            self.acc = data[-1] >> (NBITS_PER_BYTE - self.acc_nbits)
        else:
            self.buffer = data


def _get_impl_classes(impl):
    """
    Resolve the BitReader and BitWriter classes for the requested implementation.

    :param str impl: Either BITOPS_IMPL_BITSTRING or BITOPS_IMPL_PYTHON.
    :return: Tuple of (reader class, writer class)
    """
    if impl == BITOPS_IMPL_PYTHON:
        return PythonBitReader, PythonBitWriter
    if impl == BITOPS_IMPL_BITSTRING:
        try:
            import bitstring
        except ImportError:
            raise PyBufrKitError(
                'The bitstring module is not installed. Install it or use the "{}" '
                'bit operations implementation.'.format(BITOPS_IMPL_PYTHON))
        # bitstring 5 removed BitStream in favour of Reader
        if hasattr(bitstring, 'BitStream'):
            return BitStringBitReader, BitStringBitWriter
        return BitString5BitReader, BitString5BitWriter
    raise PyBufrKitError('Unknown bit operations implementation: {!r}. Must be one of {}'.format(
        impl, ', '.join(BITOPS_IMPLS)))


def get_bit_reader(s, impl=BITOPS_IMPL_BITSTRING):
    """
    Initialise and return a BitReader the given string. This function is
    intended to shield the actual implementation of BitReader away from
    the caller.

    :param s: The byte string to read from.
    :param str impl: The implementation to use, 'bitstring' or 'python'.
    :return: BitReader
    """
    return _get_impl_classes(impl)[0](s)


def get_bit_writer(impl=BITOPS_IMPL_BITSTRING):
    """
    Initialise and return a BitWriter.

    :param str impl: The implementation to use, 'bitstring' or 'python'.
    :return: BitWriter
    """
    return _get_impl_classes(impl)[1]()
