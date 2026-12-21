//! Parquet order-record benchmark. Cache immutable file metadata only.
//! Both layouts use page and row-group bounds for ticker and timestamp.
//! Sorted archives also carry a UInt32 ordinal to recover exchange order.
use crate::{
    phase,
    query::{Filter, Source},
};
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
        metadata::{PageIndexPolicy, ParquetMetaDataReader, RowGroupMetaData},
        page_index::index::Index,
        statistics::Statistics,
    },
};
use std::{error::Error, fs::File, sync::Arc};

type Fallible<T> = Result<T, Box<dyn Error>>;

pub struct Reader {
    file: Source,
    metadata: ArrowReaderMetadata,
    sorted: bool,
    monotone: bool,
}

fn bounds(group: &RowGroupMetaData, col: usize) -> (u64, u64) {
    // The flat ITCH schema uses logical UInt64 for both timestamp and symbol.
    match group.column(col).statistics() {
        Some(Statistics::Int64(s)) => (
            s.min_opt().map_or(0, |&n| n as u64),
            s.max_opt().map_or(u64::MAX, |&n| n as u64),
        ),
        _ => (0, u64::MAX),
    }
}

fn intersects(g: &RowGroupMetaData, q: &Filter) -> bool {
    let (lo, hi) = bounds(g, 0);
    let (first, last) = bounds(g, 1);
    lo < q.end && hi >= q.start && (first..=last).contains(&q.symbol)
}

// Fresh opens can discard irrelevant row groups before parsing their indexes.
// Long-lived readers have no knowledge of any particular request at open.
fn metadata(src: &Source, sorted: bool, q: Option<&Filter>) -> Fallible<Option<Reader>> {
    let mut footer = ParquetMetaDataReader::new()
        .parse_and_finish(src)?
        .into_builder();
    let mut groups = footer.take_row_groups();
    if let Some(q) = q {
        groups.retain(|g| intersects(g, q));
    }
    if groups.is_empty() {
        return Ok(None);
    }
    let key = usize::from(sorted);
    // Binary search only if both endpoints are monotone. An out-of-order
    // timestamp in chronological data cannot hide a qualifying row group.
    let monotone = groups.windows(2).all(|g| {
        let (a, b) = bounds(&g[0], key);
        let (c, d) = bounds(&g[1], key);
        a <= c && b <= d
    });
    // Keep page offsets for decoding, but only parse page statistics on
    // filter fields. Avoid retaining millions of unused min/max objects.
    let groups = groups
        .into_iter()
        .map(|group| {
            let mut builder = group.into_builder();
            let columns = builder
                .take_columns()
                .into_iter()
                .enumerate()
                .map(|(i, col)| {
                    if i < 2 {
                        Ok(col)
                    } else {
                        col.into_builder()
                            .set_column_index_offset(None)
                            .set_column_index_length(None)
                            .build()
                    }
                })
                .collect::<parquet::errors::Result<Vec<_>>>()?;
            builder.set_column_metadata(columns).build()
        })
        .collect::<parquet::errors::Result<Vec<_>>>()?;
    // Indexes occupy separate regions. A single combined read for a subset
    // of groups could span almost all unrelated groups' indexes.
    let mut columns =
        ParquetMetaDataReader::new_with_metadata(footer.set_row_groups(groups).build())
            .with_column_index_policy(PageIndexPolicy::Required);
    columns.read_page_indexes(src)?;
    let mut offsets = ParquetMetaDataReader::new_with_metadata(columns.finish()?)
        .with_offset_index_policy(PageIndexPolicy::Required);
    offsets.read_page_indexes(src)?;
    let metadata = ArrowReaderMetadata::try_new(Arc::new(offsets.finish()?), Default::default())?;
    if metadata.schema().fields().len() != 21 + usize::from(sorted) {
        return Err("wrong Parquet layout".into());
    }
    Ok(Some(Reader {
        file: src.clone(),
        metadata,
        sorted,
        monotone,
    }))
}

pub fn fresh(path: &str, sorted: bool, q: &Filter, out: &mut Vec<u8>) -> Result<u64, String> {
    let _guard = phase::start(phase::META);
    let src = Source::from_file(File::open(path).map_err(|e| e.to_string())?)
        .map_err(|e| e.to_string())?;
    let reader = metadata(&src, sorted, Some(q)).map_err(|e| e.to_string())?;
    drop(_guard);
    if let Some(reader) = reader {
        reader.select(q, out)?;
    }
    Ok(src.bytes_read())
}

impl Reader {
    pub fn open(path: &str, sorted: bool) -> Result<Self, String> {
        let _guard = phase::start(phase::META);
        let src = Source::from_file(File::open(path).map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())?;
        metadata(&src, sorted, None)
            .map_err(|e| e.to_string())?
            .ok_or_else(|| "no Parquet row groups".into())
    }

    pub fn bytes(&self) -> u64 {
        self.file.bytes_read()
    }

    pub fn select(&self, q: &Filter, out: &mut Vec<u8>) -> Result<(), String> {
        self.read(q, out).map_err(|e| e.to_string())
    }

    fn read(&self, q: &Filter, out: &mut Vec<u8>) -> Fallible<()> {
        let _guard = phase::start(phase::META);
        let meta = self.metadata.metadata();
        let all = meta.row_groups();
        let range = if self.monotone {
            let key = usize::from(self.sorted);
            let (lo, hi) = if self.sorted {
                (q.symbol, q.symbol)
            } else {
                (q.start, q.end - 1)
            };
            all.partition_point(|g| bounds(g, key).1 < lo)
                ..all.partition_point(|g| bounds(g, key).0 <= hi)
        } else {
            0..all.len()
        };
        let groups: Vec<_> = range.filter(|&i| intersects(&all[i], q)).collect();
        if groups.is_empty() {
            return Ok(());
        }
        let stats = meta.column_index().ok_or("missing Parquet column index")?;
        let offsets = meta.offset_index().ok_or("missing Parquet offset index")?;
        // Build selections independently. Page boundaries may differ by column.
        let pages = |field: usize, lo: u64, hi: u64| -> Fallible<RowSelection> {
            let mut selectors = Vec::new();
            for &i in &groups {
                let Index::INT64(ref values) = stats[i][field] else {
                    return Err("missing Parquet ITCH page statistics".into());
                };
                let loc = &offsets[i][field].page_locations;
                if loc.len() != values.indexes.len()
                    || loc.first().map(|p| p.first_row_index) != Some(0)
                {
                    return Err("inconsistent page boundaries".into());
                }
                for (j, p) in values.indexes.iter().enumerate() {
                    let end = loc
                        .get(j + 1)
                        .map_or(all[i].num_rows(), |p| p.first_row_index);
                    let n = usize::try_from(end - loc[j].first_row_index)?;
                    let pass = p.min.is_none_or(|v| v as u64 <= hi)
                        && p.max.is_none_or(|v| v as u64 >= lo);
                    selectors.push(if pass {
                        RowSelector::select(n)
                    } else {
                        RowSelector::skip(n)
                    });
                }
            }
            Ok(RowSelection::from(selectors))
        };
        let selection = pages(0, q.start, q.end - 1)?.intersection(&pages(1, q.symbol, q.symbol)?);
        if !selection.selects_any() {
            return Ok(());
        }
        // ArrowReaderMetadata clones only Arc handles, including cached indexes.
        let builder = Builder::new_with_metadata(self.file.clone(), self.metadata.clone());
        let symbol = UInt64Array::new_scalar(q.symbol);
        let ticker = ArrowPredicateFn::new(
            ProjectionMask::roots(builder.parquet_schema(), [1]),
            move |b: RecordBatch| cmp::eq(b.column(0), &symbol),
        );
        let projection = [0, 2, 3, 4, 5, 6, 7, 11, 15, 21];
        let fields = ProjectionMask::roots(
            builder.parquet_schema(),
            projection.into_iter().take(9 + usize::from(self.sorted)),
        );
        let builder = builder
            .with_row_groups(groups)
            .with_batch_size(65_536)
            .with_projection(fields)
            .with_row_selection(selection)
            .with_row_filter(RowFilter::new(vec![Box::new(ticker)]));
        drop(_guard);
        // build() may eagerly decode and apply row predicates.
        let start = out.len();
        let mut order = Vec::new();
        for batch in builder.build()? {
            let b = batch?;
            let _guard = phase::start(phase::EMIT);
            if b.num_columns() != 9 + usize::from(self.sorted)
                || b.columns().iter().any(|a| a.null_count() != 0)
            {
                return Err("unexpected nullable ITCH data".into());
            }
            macro_rules! values {
                ($i:literal, $ty:ty) => {
                    b.column($i)
                        .as_any()
                        .downcast_ref::<$ty>()
                        .ok_or("unexpected ITCH field")?
                        .values()
                };
            }
            let ts = values!(0, UInt64Array);
            let shares = values!(1, UInt32Array);
            let price = values!(2, UInt32Array);
            let kind = values!(3, UInt8Array);
            let locate = values!(4, UInt16Array);
            let tracking = values!(5, UInt16Array);
            let id = values!(6, UInt64Array);
            let mpid = values!(7, UInt32Array);
            let side = values!(8, UInt8Array);
            let ordinal = if self.sorted {
                Some(values!(9, UInt32Array))
            } else {
                None
            };
            for i in 0..b.num_rows() {
                if matches!(kind[i], b'A' | b'F') && (q.start..q.end).contains(&ts[i]) {
                    if let Some(v) = ordinal {
                        order.push((v[i], out.len()));
                    }
                    crate::orders::append(
                        out,
                        ts[i],
                        q.symbol,
                        shares[i],
                        price[i],
                        kind[i],
                        locate[i],
                        tracking[i],
                        id[i],
                        mpid[i],
                        side[i],
                    );
                }
            }
        }
        // Sorting by ticker/time can change the order of disordered inputs.
        // Charge the reordering work to Parquet. Avoid copying ordered results.
        let _guard = phase::start(phase::EMIT);
        if !order.is_sorted_by_key(|x| x.0) {
            order.sort_unstable_by_key(|x| x.0);
            let mut restored = Vec::with_capacity(out.len() - start);
            for (_, pos) in order {
                let len = 2 + usize::from(out[pos + 1]);
                restored.extend_from_slice(&out[pos..pos + len]);
            }
            out.truncate(start);
            out.extend_from_slice(&restored);
        }
        Ok(())
    }
}
