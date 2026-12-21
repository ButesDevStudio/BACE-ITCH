use super::*;
use parquet::{
    arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ArrowWriter, ProjectionMask},
    basic::{Compression, Encoding, ZstdLevel},
    file::{
        properties::{EnabledStatistics, WriterProperties},
        reader::ChunkReader,
        statistics::Statistics,
    },
};
pub fn encode(batches: &[RecordBatch], name: &str) -> Vec<u8> {
    let schema = batches[0].schema();
    let mut props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).unwrap()))
        .set_encoding(Encoding::PLAIN)
        .set_max_row_group_size(batches[0].num_rows())
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_dictionary_enabled(false);
    for f in schema.fields() {
        let key = f.name().as_str().into();
        let category = matches!(f.name().as_str(), "symbol" | "venue" | "kind" | "locate");
        match name {
            "pq-delta" if !category => {
                props = props.set_column_encoding(key, Encoding::DELTA_BINARY_PACKED)
            }
            "pq-dict" if category => props = props.set_column_dictionary_enabled(key, true),
            "pq-plain" | "pq-dict" | "pq-delta" => (),
            _ => panic!("unknown parquet method"),
        }
    }
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, Some(props.build())).unwrap();
    for b in batches {
        writer.write(b).unwrap();
        writer.flush().unwrap()
    }
    writer.into_inner().unwrap()
}
pub fn read<R: ChunkReader + 'static>(
    src: R,
    filter: Option<&query::Filter>,
    group: usize,
) -> Vec<RecordBatch> {
    let mut builder = ParquetRecordBatchReaderBuilder::try_new(src)
        .unwrap()
        .with_batch_size(group);
    if let Some(q) = filter {
        let mut ids = vec![];
        for (i, g) in builder.metadata().row_groups().iter().enumerate() {
            let bounds = |j| match g.column(j).statistics()? {
                Statistics::Int64(v) => Some((*v.min_opt()? as u64, *v.max_opt()? as u64)),
                _ => None,
            };
            if let (Some((a, b)), Some((c, d))) = (bounds(0), bounds(1)) {
                if !q.overlap(a, b, c, d) {
                    continue;
                }
            }
            ids.push(i);
        }
        let projection = ProjectionMask::roots(builder.parquet_schema(), 0..q.projection());
        builder = builder.with_row_groups(ids).with_projection(projection);
    }
    // Parquet's record reader drops schema-level metadata on output batches.
    let schema = builder.schema().clone();
    builder
        .build()
        .unwrap()
        .map(|b| {
            let b = b.unwrap();
            if filter.is_some() {
                b
            } else {
                b.with_schema(schema.clone()).unwrap()
            }
        })
        .collect()
}
