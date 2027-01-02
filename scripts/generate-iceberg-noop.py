"""Build the overwrite and competing append Iceberg v2 fixtures in the repository root.

Run with Python 3.12, pyiceberg==0.10.0, pyarrow==20.0.0 and fastavro==1.12.0.
Jepsen only substitutes the equal-width ASCII table path in uncompressed Avro.
"""
import base64
from datetime import date
import gzip
import io
from pathlib import Path
from tempfile import TemporaryDirectory

import fastavro
import pyarrow as pa
import pyarrow.parquet as pq
from pyarrow.fs import LocalFileSystem
from pyiceberg.io.pyarrow import PyArrowFile
from pyiceberg.manifest import (
    DataFile, DataFileContent, FileFormat, ManifestEntry, ManifestEntryStatus,
    write_manifest, write_manifest_list,
)
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.typedef import Record
from pyiceberg.types import DateType, LongType, NestedField

BUCKET = "catalog-00000000-0000-0000-0000-000000000000"
ROOT = f"s3://{BUCKET}/tables/11111111-1111-1111-1111-111111111111"
MANIFEST = "metadata/append.avro"
DATA = "data/dt=2024-01-01/part-1.parquet"
TARGET = Path("src/rustfs/jepsen/iceberg_fixture.edn")
APPEND_TARGET = TARGET.with_name("iceberg_append_fixture.edn")
# snapshot -> (id column, partition, data file, manifest)
ROWS = {
    101: (23, date(2024, 1, 1), DATA, MANIFEST),
    201: (24, date(2024, 1, 2), "data/dt=2024-01-02/part-2.parquet", "metadata/second.avro"),
}


def normalize(path: Path, marker: int) -> bytes:
    # Use a fixed OCF block sync marker so generation is reproducible.
    raw = path.read_bytes()
    assert raw[:4] == b"Obj\x01" and raw.count(raw[-16:]) == 2
    return raw.replace(raw[-16:], bytes([marker]) * 16)


def output_file(tmp: Path, key: str) -> PyArrowFile:
    return PyArrowFile(f"{ROOT}/{key}", str(tmp / Path(key).name), LocalFileSystem())


def row_manifest(tmp: Path, files: dict[str, bytes], snapshot: int):
    row_id, day, data_key, manifest_key = ROWS[snapshot]
    fields = [
        pa.field("id", pa.int64(), nullable=False, metadata={"PARQUET:field_id": "1"}),
        pa.field("dt", pa.date32(), nullable=False, metadata={"PARQUET:field_id": "2"}),
    ]
    row = {"id": row_id, "dt": day}
    table = pa.Table.from_pylist([row], schema=pa.schema(fields))
    out = pa.BufferOutputStream()
    pq.write_table(table, out, compression="NONE")
    data = out.getvalue().to_pybytes()
    assert pq.ParquetFile(pa.BufferReader(data)).read().to_pylist() == [row]
    files[data_key] = data
    schema = Schema(NestedField(1, "id", LongType(), required=True),
                    NestedField(2, "dt", DateType(), required=True))
    spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, name="dt",
                                        transform=IdentityTransform()))
    entry = DataFile.from_args(
        content=DataFileContent.DATA, file_path=f"{ROOT}/{data_key}", file_format=FileFormat.PARQUET,
        partition=Record((day - date(1970, 1, 1)).days), record_count=1,
        file_size_in_bytes=len(data), sort_order_id=0,
    )

    with write_manifest(2, spec, schema, output_file(tmp, manifest_key), snapshot, "null") as writer:
        writer.add(ManifestEntry.from_args(status=ManifestEntryStatus.ADDED, snapshot_id=snapshot,
                                           sequence_number=None, file_sequence_number=None,
                                           data_file=entry))
    files[manifest_key] = normalize(tmp / Path(manifest_key).name, 1 if snapshot == 101 else 7)
    return writer.to_manifest_file()


# (snapshot, parent, visible row snapshots in commit order)
LISTS = [
    (101, None, [101]), (102, 101, [101]), (201, None, [201]),
    (201, 101, [101, 201]), (101, 201, [201, 101]),
]


def list_key(snapshot, parent):
    suffix = "-retry" if parent and snapshot != 102 else ""
    return f"metadata/snap-{snapshot}{suffix}.avro"


def fixture(tmp: Path) -> dict[str, bytes]:
    files = {}
    manifests = {id_: row_manifest(tmp, files, id_) for id_ in ROWS}
    for marker, (snapshot, parent, visible) in enumerate(LISTS, start=2):
        key = list_key(snapshot, parent)
        # The losing writer reuses its uncommitted manifest. Only its list
        # changes, assigning sequence 2 while inheriting the winner at 1.
        for seq, writer_id in enumerate(visible, start=1):
            m = manifests[writer_id]
            m.sequence_number = m.min_sequence_number = seq
        with write_manifest_list(2, output_file(tmp, key), snapshot, parent,
                                 2 if parent else 1, "null") as writer:
            writer.add_manifests([manifests[i] for i in visible])
        files[key] = normalize(tmp / Path(key).name, marker)
    return files


def validate(files: dict[str, bytes]) -> None:
    for target in [BUCKET, BUCKET.replace("0", "f")]:
        root = ROOT.replace(BUCKET, target).replace("1", "a")

        def read(key, count):
            raw = files[key]
            assert raw.count(ROOT.encode()) == count
            return fastavro.reader(io.BytesIO(raw.replace(ROOT.encode(), root.encode())))

        for snapshot, (_, day, data_key, manifest_key) in ROWS.items():
            [entry] = list(read(manifest_key, 1))
            assert entry["status"] == 1 and entry["snapshot_id"] == snapshot
            assert entry["data_file"]["file_path"] == f"{root}/{data_key}"
            assert entry["data_file"]["partition"]["dt"] == day
            assert entry["data_file"]["record_count"] == 1
            assert entry["data_file"]["file_size_in_bytes"] == len(files[data_key])
        for snapshot, parent, visible in LISTS:
            listing = read(list_key(snapshot, parent), len(visible))
            assert listing.metadata["snapshot-id"] == str(snapshot)
            assert listing.metadata["parent-snapshot-id"] == (str(parent) if parent else "null")
            assert listing.metadata["sequence-number"] == ("2" if parent else "1")
            for seq, (row_id, item) in enumerate(zip(visible, listing, strict=True), start=1):
                manifest_key = ROWS[row_id][3]
                assert item["manifest_path"] == f"{root}/{manifest_key}"
                assert item["added_snapshot_id"] == row_id
                assert item["sequence_number"] == item["min_sequence_number"] == seq
                assert item["manifest_length"] == len(files[manifest_key])


def save(path, files):
    lines = [";; Generated by scripts/generate-iceberg-noop.py", "{"]
    for name, raw in files.items():
        packed = base64.b64encode(gzip.compress(raw, mtime=0)).decode()
        lines.append(f' "{name}" "{packed}"')
    path.write_text("\n".join(lines + ["}", ""]))


if __name__ == "__main__":
    with TemporaryDirectory(dir=".") as directory:
        files = fixture(Path(directory))
        validate(files)
        original = [DATA, MANIFEST, list_key(101, None), list_key(102, 101)]
        save(TARGET, {k: files[k] for k in original})
        save(APPEND_TARGET, {k: v for k, v in files.items() if k not in original})
