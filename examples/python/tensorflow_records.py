"""Convert one verified numeric Pangrova Parquet interval into a local TFRecord shard.

Run convert() in the Arrow application. Only the child interpreter imports
TensorFlow. The reader can use training_batches() without Pangrova or PyArrow.
"""
import hashlib
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

import numpy as np


MAX_ROWS = 1_048_576
BATCH_ROWS = 1024


def _stage(source, digest, request, work):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from pangrova.dataset import DatasetRangeRequest
    from parquet_dataset_export import FOOTER_KEY, MAX_FILE_BYTES, range_footer

    if not isinstance(request, DatasetRangeRequest):
        raise ValueError("Expected an exact Dataset interval")

    rows = request.stop - request.start
    if request.columns != ("id", "score") or not 0 < rows <= MAX_ROWS:
        raise ValueError("Expected a bounded id, score projection")
    with Path(source).open("rb") as file:
        if not 0 < file.seek(0, 2) <= MAX_FILE_BYTES:
            raise ValueError("Invalid Parquet artifact size")
        file.seek(0)
        actual = hashlib.sha256()
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            actual.update(chunk)
        if actual.hexdigest() != digest:
            raise ValueError("Parquet file differs from its verified artifact")
        file.seek(0)
        with pq.ParquetFile(file) as reader:
            info = reader.metadata
            schema = reader.schema_arrow
            footer = (info.metadata or {}).get(FOOTER_KEY)
            if (info.num_rows != rows or tuple(schema.names) != request.columns
                    or schema.types != [pa.int64(), pa.int32()] or not footer):
                raise ValueError("Expected a declared BIGINT and INTEGER interval")
            if footer != range_footer(request):
                raise ValueError("Parquet publication differs from its assigned interval")
            arrays = [np.lib.format.open_memmap(work / f"{name}.npy", mode="w+", dtype=dtype, shape=(rows,))
                      for name, dtype in zip(request.columns, (np.int64, np.int32))]
            offset = 0
            for batch in reader.iter_batches(batch_size=BATCH_ROWS, use_threads=False):
                stop = offset + batch.num_rows
                if stop > rows or any(column.null_count for column in batch.columns):
                    raise ValueError("Unexpected row count or null training value")
                for values, column in zip(arrays, batch.columns):
                    values[offset:stop] = column.to_numpy()
                offset = stop
            if offset != rows:
                raise ValueError("Incomplete Parquet interval")
            for values in arrays:
                values.flush()


def convert(source, sha256, request, destination, *, tensorflow_python):
    """Reopen, write and compare before atomically publishing one new file."""
    target = Path(destination)
    if target.exists() or target.is_symlink():
        raise FileExistsError(target)
    with TemporaryDirectory(dir=target.parent) as temp:
        work = Path(temp)
        _stage(source, sha256, request, work)
        subprocess.run([str(tensorflow_python), "-I", str(Path(__file__).resolve()), str(work),
                        request.manifest.manifest_sha256, str(request.start), str(request.stop)],
                       check=True, timeout=300)
        target.hardlink_to(work / "part.tfrecord")


def training_batches(path, manifest_sha256, start, stop):
    """Read the exact ordinal interval as deterministic INT64 and INT32 tensors."""
    import tensorflow as tf

    if not 0 <= start < stop or stop - start > MAX_ROWS:
        raise ValueError("Invalid training interval")
    fields = {name: tf.io.FixedLenFeature([], tf.string) for name in ("manifest", "id", "score")}
    fields["start"] = tf.io.FixedLenFeature([], tf.int64)

    def parse(index, record):
        row = tf.io.parse_single_example(record, fields)
        position = start + index * BATCH_ROWS
        count = tf.minimum(tf.cast(BATCH_ROWS, tf.int64), stop - position)
        tf.debugging.assert_equal(row["manifest"], manifest_sha256)
        tf.debugging.assert_equal(row["start"], position)
        ids = tf.ensure_shape(tf.io.parse_tensor(row["id"], tf.int64), [None])
        scores = tf.ensure_shape(tf.io.parse_tensor(row["score"], tf.int32), [None])
        tf.debugging.assert_equal(tf.size(ids, out_type=tf.int64), count)
        tf.debugging.assert_equal(tf.size(scores, out_type=tf.int64), count)
        return ids, scores

    batches = (stop - start + BATCH_ROWS - 1) // BATCH_ROWS
    records = tf.data.TFRecordDataset([str(path)], num_parallel_reads=1)
    return records.apply(tf.data.experimental.assert_cardinality(batches)).enumerate().map(parse).prefetch(1)


def _write(work, manifest, start, stop):
    import tensorflow as tf

    def binary(value):
        return tf.train.Feature(bytes_list=tf.train.BytesList(value=[value]))

    ids, scores = (np.load(work / f"{name}.npy", allow_pickle=False, mmap_mode="r") for name in ("id", "score"))
    target = work / "part.tfrecord"
    with tf.io.TFRecordWriter(str(target)) as writer:
        for i in range(0, stop - start, BATCH_ROWS):
            fields = {"manifest": binary(manifest.encode("ascii")),
                      "start": tf.train.Feature(int64_list=tf.train.Int64List(value=[start + i])),
                      "id": binary(tf.io.serialize_tensor(ids[i:i + BATCH_ROWS]).numpy()),
                      "score": binary(tf.io.serialize_tensor(scores[i:i + BATCH_ROWS]).numpy())}
            writer.write(tf.train.Example(features=tf.train.Features(feature=fields)).SerializeToString())
    count = 0
    for keys, labels in training_batches(target, manifest, start, stop):
        end = count + len(keys)
        np.testing.assert_array_equal(keys.numpy(), ids[count:end])
        np.testing.assert_array_equal(labels.numpy(), scores[count:end])
        count = end
    if count != stop - start:
        raise ValueError("Incomplete TFRecord interval")


if __name__ == "__main__":
    _write(Path(sys.argv[1]), sys.argv[2], int(sys.argv[3]), int(sys.argv[4]))
