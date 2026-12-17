"""Make a dataset with three times the rows, to test a much larger volume.

Run through `python run.py triple`. The generator cannot make more than twice the volume, so
every raw file is copied with its rows three times. The second and third copy get their own
event, session, order and customer ids, as if two more shops of the same size had opened.
Times, prices and products stay the same, and Finance's corrections are copied for the new
orders too. So every promotion must sell exactly three times as much.
"""

import csv
import shutil
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

ORIGINAL, TRIPLE = Path("/home/jovyan/data/history"), Path("/home/jovyan/data/triple")
UNFINISHED = TRIPLE.with_name("triple.unfinished")
COPIES = 3
WRITERS = 3  # processes; each one holds one file in memory
TEXT_IDS = ("event_id", "session_id", "order_id")
CUSTOMERS_PER_COPY = 10_000_000  # the original numbers have at most 7 digits


def with_new_ids(table, copy):
    """Return the same rows as if they came from another shop. Copy 0 stays as it is."""
    if copy == 0:
        return table
    for name in table.column_names:
        column, kind = table[name], table.schema.field(name).type
        if name in TEXT_IDS:
            column = pc.binary_join_element_wise(column, pa.scalar(str(copy), kind), "-")
        elif name == "customer_id" and pa.types.is_integer(kind):
            is_shopper = pc.greater(column, 0)  # guests are empty or 0, and stay guests
            column = pc.if_else(is_shopper, pc.add(column, copy * CUSTOMERS_PER_COPY), column)
        elif name == "customer_id":  # C0000042 becomes C10000042
            number = pc.add(pc.cast(pc.utf8_slice_codeunits(column, 1), pa.int64()),
                            copy * CUSTOMERS_PER_COPY)
            column = pc.binary_join_element_wise(pa.scalar("C"), pc.cast(number, pa.string()), "")
        else:
            continue
        table = table.set_column(table.schema.get_field_index(name), table.schema.field(name),
                                 column.cast(kind))
    return table


def copy_corrections(path, target):
    with open(path, encoding="utf-8", newline="") as file:
        header, *rows = csv.reader(file)
    position = header.index("order_id")
    with open(target, "w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)
        for copy in range(1, COPIES):
            writer.writerows([*row[:position], f"{row[position]}-{copy}", *row[position + 1:]]
                             for row in rows)


def copy_file(path):
    target = UNFINISHED / path.relative_to(ORIGINAL)
    target.parent.mkdir(parents=True, exist_ok=True)
    if "corrections" in path.parts:
        copy_corrections(path, target)
        return 0
    if "reference" in path.parts:
        shutil.copy(path, target)
        return 0
    source = pq.ParquetFile(path)
    table = source.read()
    tripled = pa.concat_tables([with_new_ids(table, copy) for copy in range(COPIES)])
    pq.write_table(tripled, target, compression=source.metadata.row_group(0).column(0).compression)
    return tripled.num_rows


def main():
    if TRIPLE.exists():
        print(f"{TRIPLE} is already finished")
        return
    shutil.rmtree(UNFINISHED, ignore_errors=True)
    paths = [path for path in ORIGINAL.rglob("*") if path.is_file()]
    with ProcessPoolExecutor(WRITERS) as writers:
        rows = sum(writers.map(copy_file, paths, chunksize=16))
    UNFINISHED.rename(TRIPLE)
    size = sum(path.stat().st_size for path in TRIPLE.rglob("*") if path.is_file())
    print(f"{len(paths):,} files, {rows:,} rows of events and order lines, "
          f"{size / 1024**3:.1f} GiB")


if __name__ == "__main__":
    main()
