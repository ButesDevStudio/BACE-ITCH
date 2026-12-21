//! Full A/F records from the same indexed, time-ordered ITCH Parquet files as tuned.rs.
use crate::query::{Filter, Source};
use arrow::array::{Array, UInt16Array, UInt32Array, UInt64Array, UInt8Array};
use arrow::compute::kernels::cmp;
use arrow::record_batch::RecordBatch;
use parquet::{
    arrow::{
        arrow_reader::{
            ArrowPredicateFn, ArrowReaderMetadata, ParquetRecordBatchReaderBuilder as Builder,
            RowFilter, RowSelection, RowSelector,
        },
        ProjectionMask,
    },
    file::{
        metadata::{PageIndexPolicy, ParquetMetaDataReader},
        page_index::index::Index,
        statistics::Statistics,
    },
};
use std::{error::Error, fs::File, sync::Arc};

pub(crate) fn select(path: &str, q: &Filter, out: &mut Vec<u8>) -> Result<u64, String> {
    read(path, q, out).map_err(|e| e.to_string())
}

fn read(path: &str, q: &Filter, out: &mut Vec<u8>) -> Result<u64, Box<dyn Error>> {
    let src = Source::from_file(File::open(path)?)?;
    let mut footer = ParquetMetaDataReader::new()
        .parse_and_finish(&src)?
        .into_builder();
    let overlaps = |lo: Option<i64>, hi: Option<i64>| {
        lo.is_none_or(|t| t < q.end as i64) && hi.is_none_or(|t| t >= q.start as i64)
    };
    let mut groups = footer.take_row_groups();
    groups.retain(|g| match g.column(0).statistics() {
        Some(Statistics::Int64(ts)) => overlaps(ts.min_opt().copied(), ts.max_opt().copied()),
        _ => true,
    });
    if groups.is_empty() {
        return Ok(src.bytes_read());
    }

    // Fetch the two separate index regions only for candidate row groups.
    let mut index = ParquetMetaDataReader::new_with_metadata(footer.set_row_groups(groups).build())
        .with_column_index_policy(PageIndexPolicy::Required);
    index.read_page_indexes(&src)?;
    let mut footer = index.finish()?.into_builder();
    let columns = footer
        .take_column_index()
        .ok_or("missing Parquet column index")?;
    let mut index = ParquetMetaDataReader::new_with_metadata(footer.build())
        .with_offset_index_policy(PageIndexPolicy::Required);
    index.read_page_indexes(&src)?;
    let meta = index.finish()?;
    let offsets = meta.offset_index().ok_or("missing Parquet offset index")?;
    let mut pages = Vec::new();
    for (i, group) in meta.row_groups().iter().enumerate() {
        let Index::INT64(ts) = &columns[i][0] else {
            return Err("expected ITCH nanosecond timestamp index".into());
        };
        let loc = &offsets[i][0].page_locations;
        if loc.len() != ts.indexes.len() || loc.first().map(|p| p.first_row_index) != Some(0) {
            return Err("inconsistent Parquet timestamp pages".into());
        }
        for (j, page) in ts.indexes.iter().enumerate() {
            let end = loc
                .get(j + 1)
                .map_or(group.num_rows(), |p| p.first_row_index);
            let n = usize::try_from(end - loc[j].first_row_index)?;
            pages.push(if overlaps(page.min, page.max) {
                RowSelector::select(n)
            } else {
                RowSelector::skip(n)
            });
        }
    }
    let selection = RowSelection::from(pages);
    if !selection.selects_any() {
        return Ok(src.bytes_read());
    }

    // Decode the symbol once. Its equality predicate selects rows for the
    // remaining nine fields and also gives us the exact original symbol.
    let data = ArrowReaderMetadata::try_new(Arc::new(meta), Default::default())?;
    let builder = Builder::new_with_metadata(src.clone(), data);
    let symbol = UInt64Array::new_scalar(q.symbol);
    let ticker = ArrowPredicateFn::new(
        ProjectionMask::roots(builder.parquet_schema(), [1]),
        move |b: RecordBatch| cmp::eq(b.column(0), &symbol),
    );
    let fields = ProjectionMask::roots(builder.parquet_schema(), [0, 2, 3, 4, 5, 6, 7, 11, 15]);
    let reader = builder
        .with_batch_size(65_536)
        .with_projection(fields)
        .with_row_selection(selection)
        .with_row_filter(RowFilter::new(vec![Box::new(ticker)]))
        .build()?;
    for batch in reader {
        let b = batch?;
        if b.num_columns() != 9 || b.columns().iter().any(|a| a.null_count() != 0) {
            return Err("unexpected Parquet ITCH fields".into());
        }
        macro_rules! values {
            ($i:literal, $ty:ty) => {
                b.column($i)
                    .as_any()
                    .downcast_ref::<$ty>()
                    .ok_or("unexpected Parquet ITCH type")?
                    .values()
            };
        }
        let ts = values!(0, UInt64Array);
        let qty = values!(1, UInt32Array);
        let price = values!(2, UInt32Array);
        let kind = values!(3, UInt8Array);
        let locate = values!(4, UInt16Array);
        let tracking = values!(5, UInt16Array);
        let order_id = values!(6, UInt64Array);
        let mpid = values!(7, UInt32Array);
        let side = values!(8, UInt8Array);
        for i in 0..b.num_rows() {
            if matches!(kind[i], b'A' | b'F') && (q.start..q.end).contains(&ts[i]) {
                crate::orders::append(
                    out,
                    ts[i],
                    q.symbol,
                    qty[i],
                    price[i],
                    kind[i],
                    locate[i],
                    tracking[i],
                    order_id[i],
                    mpid[i],
                    side[i],
                );
            }
        }
    }
    Ok(src.bytes_read())
}
