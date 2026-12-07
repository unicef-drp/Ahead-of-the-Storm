"""Verify the system codec linkage in the Linux synthetic dashboard image."""

from ctypes import CDLL, c_char_p, c_uint
from pathlib import Path
from subprocess import check_output

from PIL import _imaging
import pyarrow as pa
from pyarrow import _parquet, parquet


def needed(path):
    return set(check_output(["scanelf", "-BF", "%n", str(path)], text=True).strip().split(","))


def main():
    system_lib = Path("/usr/lib")
    assert Path(pa.__file__).resolve().is_relative_to(system_lib), pa.__file__
    parquet_lib = system_lib / "libparquet.so.2600"
    arrow_lib = system_lib / "libarrow.so.2600"
    assert parquet_lib.name in needed(_parquet.__file__)
    assert arrow_lib.name in needed(parquet_lib)
    assert {"libz.so.1", "libzstd.so.1"} <= needed(arrow_lib)
    assert "libz.so.1" in needed(_imaging.__file__)

    # Resolve the versions through Arrow's own dependency scope.
    arrow = CDLL(str(arrow_lib))
    arrow.ZSTD_versionNumber.restype = c_uint
    arrow.zlibVersion.restype = c_char_p
    zstd = arrow.ZSTD_versionNumber()
    zlib = arrow.zlibVersion().decode("ascii")
    assert zstd >= 10600, zstd
    assert tuple(map(int, zlib.split("."))) >= (1, 4), zlib

    # Exercise both native codecs with ordinary, invented Parquet content.
    table = pa.table({"exposure": [3, 12]})
    for codec in ("gzip", "zstd"):
        with pa.BufferOutputStream() as sink:
            parquet.write_table(table, sink, compression=codec)
            encoded = sink.getvalue()
        with parquet.ParquetFile(encoded) as data:
            assert data.metadata.row_group(0).column(0).compression.lower() == codec
            assert data.read().equals(table), codec
    print(f"Verified system-linked Arrow codecs: Zstd version number {zstd}, zlib {zlib}")


if __name__ == "__main__":
    main()
