//! Parquet metadata as SQL table functions, read through the session's object stores (S3 included).
//!
//! A query sees a parquet file through the rows it selects: its footer (row groups, statistics, encodings, page offsets) and its column
//! dictionaries are out of reach, so learning a file's key range or its distinct keys means scanning the column. These functions read
//! them directly:
//!
//! - `parquet_metadata('<file, directory or glob>')`: one row per file, row group and column, from the footer alone. The columns are
//!   datafusion-cli's (same names, order and text), followed by ours; the CLI's opens local files only.
//! - `parquet_dictionary('<file, directory or glob>', '<column>')`: the values of the column's dictionary page, per file and row group,
//!   one footer and one small range read per row group. A chunk whose data pages are not all dictionary encoded (the writer fell back
//!   to plain encoding) is flagged `complete = false`: its dictionary is not all its values, read the column for it instead.
//!
//! - `parquet_schema('<file, directory or glob>')`: one row per file and leaf column, from the footer alone: the parquet types
//!   (physical, logical, converted, repetition, levels, precision and scale, field id), the Arrow type the file reads as (its embedded
//!   Arrow schema when it has one) and the type a table over it gets with the session's options (`binary_as_string`,
//!   `schema_force_view_types`), which is what `DESCRIBE` shows. Files that disagree show up as such, where `DESCRIBE` merges them.
//!
//! Files are read `datafusion.execution.meta_fetch_concurrency` at a time; footers go through the session's file metadata cache, which
//! the parquet reader also uses, so a later scan of the same files does not fetch them again.

use std::sync::Arc;

use async_trait::async_trait;
use bytes::{Buf, Bytes};
use datafusion::arrow::array::{
    ArrayRef, BooleanArray, BooleanBuilder, Int32Builder, Int64Array, Int64Builder, RecordBatch, StringArray, StringBuilder, UInt64Array,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableFunctionArgs, TableFunctionImpl, TableProvider};
use datafusion::common::{DataFusionError, Result, ScalarValue, plan_err};
use datafusion::datasource::TableType;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata;
use datafusion::logical_expr::Expr;
use datafusion::datasource::physical_plan::parquet::{transform_binary_to_string, transform_schema_to_view};
use datafusion::parquet::arrow::parquet_to_arrow_schema;
use datafusion::parquet::basic::{ConvertedType, DecimalType, Encoding, IntType, LogicalType, PageType, TimeUnit, Type as PhysicalType};
use datafusion::parquet::data_type::{ByteArray, FixedLenByteArray};
use datafusion::parquet::column::page::{Page, PageReader};
use datafusion::parquet::file::metadata::{ColumnChunkMetaData, PageIndexPolicy, ParquetMetaData};
use datafusion::parquet::file::reader::{ChunkReader, Length};
use datafusion::parquet::file::serialized_reader::SerializedPageReader;
use datafusion::parquet::file::statistics::Statistics;
use datafusion::physical_plan::ExecutionPlan;
use futures::{StreamExt, TryStreamExt};
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt};

/// Registers `parquet_metadata`, `parquet_dictionary` and `parquet_schema` on a context.
pub(crate) fn register(context: &datafusion::prelude::SessionContext) {
    context.register_udtf("parquet_metadata", Arc::new(ParquetMetadataFunction));
    context.register_udtf("parquet_dictionary", Arc::new(ParquetDictionaryFunction));
    context.register_udtf("parquet_schema", Arc::new(ParquetSchemaFunction));
}

/// A string literal argument.
fn string_argument(function: &str, exprs: &[Expr], index: usize, name: &str) -> Result<String> {
    match exprs.get(index) {
        Some(Expr::Literal(ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)), _)) => {
            Ok(s.clone())
        }
        // Double quotes, as the CLI takes them: func("x.parquet")
        Some(Expr::Column(column)) => Ok(column.name.clone()),
        _ => plan_err!("{function}: argument {} ({name}) must be a string literal", index + 1),
    }
}

/// The parquet files of a location (a file, a directory or a glob), in name order, with the store they are read from.
async fn list_files(state: &dyn Session, location: &str) -> Result<(Arc<dyn ObjectStore>, Vec<ObjectMeta>)> {
    let url = ListingTableUrl::parse(location)?;
    let store = state.runtime_env().object_store(url.object_store())?;
    let mut files: Vec<ObjectMeta> = url.list_all_files(state, store.as_ref(), ".parquet").await?.try_collect().await?;
    files.sort_by(|a, b| a.location.cmp(&b.location));
    Ok((store, files))
}

/// A file's footer, through the session's file metadata cache. Without its page index: none of these functions reads it, and it can be
/// many times the footer's size (656 KB before a 23 KB footer in LSEG's files), a second request when the size hint does not cover it.
/// A later scan that wants it loads it then, into the same cache entry.
async fn footer(state: &dyn Session, store: &dyn ObjectStore, file: &ObjectMeta) -> Result<Arc<ParquetMetaData>> {
    let parquet = &state.config_options().execution.parquet;
    DFParquetMetadata::new(store, file)
        .with_metadata_size_hint(parquet.metadata_size_hint)
        .with_page_index_policy(Some(PageIndexPolicy::Skip))
        .with_file_metadata_cache(Some(state.runtime_env().cache_manager.get_file_metadata_cache()))
        .fetch_metadata()
        .await
}

/// The footers of a location's files, in name order, `meta_fetch_concurrency` at a time.
async fn footers(state: &dyn Session, location: &str) -> Result<Vec<(ObjectMeta, Arc<ParquetMetaData>)>> {
    let (store, files) = list_files(state, location).await?;
    let concurrency = state.config_options().execution.meta_fetch_concurrency.get();
    futures::stream::iter(files)
        .map(|file| {
            let store = Arc::clone(&store);
            async move { footer(state, store.as_ref(), &file).await.map(|m| (file, m)) }
        })
        .buffered(concurrency)
        .try_collect()
        .await
}

/// Whether every data page of a chunk is dictionary encoded, so that its dictionary holds all its values: from the page encoding
/// statistics when the writer wrote them, otherwise from the encodings (a chunk using PLAIN besides a dictionary may have fallen back;
/// with only v2's `RLE_DICTIONARY`, PLAIN is also the dictionary page's own encoding, so that case is not decided). None: unknown.
fn all_dictionary_encoded(column: &ColumnChunkMetaData) -> Option<bool> {
    if column.dictionary_page_offset().is_none() {
        return Some(false);
    }
    if let Some(mask) = column.page_encoding_stats_mask() {
        return Some(mask.is_only(Encoding::PLAIN_DICTIONARY) || mask.is_only(Encoding::RLE_DICTIONARY));
    }
    if let Some(stats) = column.page_encoding_stats() {
        return Some(stats.iter().filter(|s| matches!(s.page_type, PageType::DATA_PAGE | PageType::DATA_PAGE_V2)).all(|s| {
            s.encoding == Encoding::PLAIN_DICTIONARY || s.encoding == Encoding::RLE_DICTIONARY
        }));
    }
    let encodings: Vec<Encoding> = column.encodings().collect();
    if encodings.contains(&Encoding::PLAIN_DICTIONARY) {
        // Parquet v1: the dictionary page and the data pages both say PLAIN_DICTIONARY, a fallback adds PLAIN
        return Some(!encodings.contains(&Encoding::PLAIN));
    }
    None
}

// From datafusion-cli 56.0.0 (src/functions.rs, Apache-2.0): the same text for the same statistics as the CLI's parquet_metadata.
fn convert_parquet_statistics(value: &Statistics, converted_type: ConvertedType) -> (Option<String>, Option<String>) {
    match (value, converted_type) {
        (Statistics::Boolean(val), _) => (val.min_opt().map(std::string::ToString::to_string), val.max_opt().map(std::string::ToString::to_string)),
        (Statistics::Int32(val), _) => (val.min_opt().map(std::string::ToString::to_string), val.max_opt().map(std::string::ToString::to_string)),
        (Statistics::Int64(val), _) => (val.min_opt().map(std::string::ToString::to_string), val.max_opt().map(std::string::ToString::to_string)),
        (Statistics::Int96(val), _) => (val.min_opt().map(std::string::ToString::to_string), val.max_opt().map(std::string::ToString::to_string)),
        (Statistics::Float(val), _) => (val.min_opt().map(std::string::ToString::to_string), val.max_opt().map(std::string::ToString::to_string)),
        (Statistics::Double(val), _) => (val.min_opt().map(std::string::ToString::to_string), val.max_opt().map(std::string::ToString::to_string)),
        (Statistics::ByteArray(val), ConvertedType::UTF8) => {
            (val.min_opt().map(byte_array_to_string), val.max_opt().map(byte_array_to_string))
        }
        (Statistics::ByteArray(val), _) => (val.min_opt().map(std::string::ToString::to_string), val.max_opt().map(std::string::ToString::to_string)),
        (Statistics::FixedLenByteArray(val), ConvertedType::UTF8) => {
            (val.min_opt().map(fixed_len_byte_array_to_string), val.max_opt().map(fixed_len_byte_array_to_string))
        }
        (Statistics::FixedLenByteArray(val), _) => (val.min_opt().map(std::string::ToString::to_string), val.max_opt().map(std::string::ToString::to_string)),
    }
}

/// Convert to a string if it has utf8 encoding, otherwise print bytes directly (datafusion-cli)
fn byte_array_to_string(val: &ByteArray) -> String {
    val.as_utf8().map_or_else(|_e| val.to_string(), std::string::ToString::to_string)
}

/// Convert to a string if it has utf8 encoding, otherwise print bytes directly (datafusion-cli)
fn fixed_len_byte_array_to_string(val: &FixedLenByteArray) -> String {
    val.as_utf8().map_or_else(|_e| val.to_string(), std::string::ToString::to_string)
}

/// What a table function computes when its table is scanned (the files are read when the query runs, not when it is planned).
#[derive(Debug, Clone)]
enum Computed {
    Metadata { location: String },
    Dictionary { location: String, column: String },
    Schema { location: String },
}

#[derive(Debug)]
struct ComputedTable {
    schema: SchemaRef,
    computed: Computed,
}

#[async_trait]
impl TableProvider for ComputedTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Temporary
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = Arc::clone(&self.schema);
        let batch = match &self.computed {
            Computed::Metadata { location } => metadata_batch(state, location, Arc::clone(&schema)).await?,
            Computed::Dictionary { location, column } => dictionary_batch(state, location, column, Arc::clone(&schema)).await?,
            Computed::Schema { location } => schema_batch(state, location, Arc::clone(&schema)).await?,
        };
        Ok(MemorySourceConfig::try_new_exec(&[vec![batch]], schema, projection.cloned())?)
    }
}

// ---------------------------------------------------------------------------------------------------------------------------------
// parquet_metadata
// ---------------------------------------------------------------------------------------------------------------------------------

#[derive(Debug)]
struct ParquetMetadataFunction;

/// The CLI's 23 columns, in its order, then ours.
fn metadata_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("filename", DataType::Utf8, true),
        Field::new("row_group_id", DataType::Int64, true),
        Field::new("row_group_num_rows", DataType::Int64, true),
        Field::new("row_group_num_columns", DataType::Int64, true),
        Field::new("row_group_bytes", DataType::Int64, true),
        Field::new("column_id", DataType::Int64, true),
        Field::new("file_offset", DataType::Int64, true),
        Field::new("num_values", DataType::Int64, true),
        Field::new("path_in_schema", DataType::Utf8, true),
        Field::new("type", DataType::Utf8, true),
        Field::new("stats_min", DataType::Utf8, true),
        Field::new("stats_max", DataType::Utf8, true),
        Field::new("stats_null_count", DataType::Int64, true),
        Field::new("stats_distinct_count", DataType::Int64, true),
        Field::new("stats_min_value", DataType::Utf8, true),
        Field::new("stats_max_value", DataType::Utf8, true),
        Field::new("compression", DataType::Utf8, true),
        Field::new("encodings", DataType::Utf8, true),
        Field::new("index_page_offset", DataType::Int64, true),
        Field::new("dictionary_page_offset", DataType::Int64, true),
        Field::new("data_page_offset", DataType::Int64, true),
        Field::new("total_compressed_size", DataType::Int64, true),
        Field::new("total_uncompressed_size", DataType::Int64, true),
        // Not in the CLI
        Field::new("file_size", DataType::UInt64, true),
        Field::new("stats_min_exact", DataType::Boolean, true),
        Field::new("stats_max_exact", DataType::Boolean, true),
        Field::new("all_dictionary_encoded", DataType::Boolean, true),
    ]))
}

impl TableFunctionImpl for ParquetMetadataFunction {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let exprs = args.exprs();
        if exprs.len() != 1 {
            return plan_err!("parquet_metadata takes one argument: a file, a directory or a glob");
        }
        let location = string_argument("parquet_metadata", exprs, 0, "location")?;
        let schema = metadata_schema();
        Ok(Arc::new(ComputedTable { schema, computed: Computed::Metadata { location } }))
    }
}

#[allow(clippy::cast_possible_wrap, clippy::too_many_lines)] // a footer's indices and counts fit in i64 (the CLI casts them alike); one builder per CLI column
async fn metadata_batch(state: &dyn Session, location: &str, schema: SchemaRef) -> Result<RecordBatch> {
    let footers = footers(state, location).await?;

    // As the CLI builds them (datafusion-cli 56.0.0, ParquetMetadataFunc), the filename being the object's path in its store
    let mut filename_arr: Vec<String> = Vec::new();
    let mut row_group_id_arr = Vec::new();
    let mut row_group_num_rows_arr = Vec::new();
    let mut row_group_num_columns_arr = Vec::new();
    let mut row_group_bytes_arr = Vec::new();
    let mut column_id_arr = Vec::new();
    let mut file_offset_arr = Vec::new();
    let mut num_values_arr = Vec::new();
    let mut path_in_schema_arr = Vec::new();
    let mut type_arr = Vec::new();
    let mut stats_min_arr = Vec::new();
    let mut stats_max_arr = Vec::new();
    let mut stats_null_count_arr = Vec::new();
    let mut stats_distinct_count_arr = Vec::new();
    let mut stats_min_value_arr = Vec::new();
    let mut stats_max_value_arr = Vec::new();
    let mut compression_arr = Vec::new();
    let mut encodings_arr = Vec::new();
    let mut index_page_offset_arr = Vec::new();
    let mut dictionary_page_offset_arr = Vec::new();
    let mut data_page_offset_arr = Vec::new();
    let mut total_compressed_size_arr = Vec::new();
    let mut total_uncompressed_size_arr = Vec::new();
    let mut file_size_arr = Vec::new();
    let mut stats_min_exact_arr = Vec::new();
    let mut stats_max_exact_arr = Vec::new();
    let mut all_dictionary_encoded_arr = Vec::new();
    let mut encodings = Vec::new();
    for (file, metadata) in &footers {
        for (rg_idx, row_group) in metadata.row_groups().iter().enumerate() {
            for (col_idx, column) in row_group.columns().iter().enumerate() {
                filename_arr.push(file.location.to_string());
                row_group_id_arr.push(rg_idx as i64);
                row_group_num_rows_arr.push(row_group.num_rows());
                row_group_num_columns_arr.push(row_group.num_columns() as i64);
                row_group_bytes_arr.push(row_group.total_byte_size());
                column_id_arr.push(col_idx as i64);
                file_offset_arr.push(column.file_offset());
                num_values_arr.push(column.num_values());
                path_in_schema_arr.push(column.column_path().to_string());
                type_arr.push(column.column_type().to_string());
                let converted_type = column.column_descr().converted_type();
                if let Some(s) = column.statistics() {
                    let (min_val, max_val) = convert_parquet_statistics(s, converted_type);
                    stats_min_arr.push(min_val.clone());
                    stats_max_arr.push(max_val.clone());
                    stats_null_count_arr.push(s.null_count_opt().map(|c| c as i64));
                    stats_distinct_count_arr.push(s.distinct_count_opt().map(|c| c as i64));
                    stats_min_value_arr.push(min_val);
                    stats_max_value_arr.push(max_val);
                    stats_min_exact_arr.push(Some(s.min_is_exact()));
                    stats_max_exact_arr.push(Some(s.max_is_exact()));
                } else {
                    stats_min_arr.push(None);
                    stats_max_arr.push(None);
                    stats_null_count_arr.push(None);
                    stats_distinct_count_arr.push(None);
                    stats_min_value_arr.push(None);
                    stats_max_value_arr.push(None);
                    stats_min_exact_arr.push(None);
                    stats_max_exact_arr.push(None);
                }
                compression_arr.push(format!("{:?}", column.compression()));
                encodings.clear();
                encodings.extend(column.encodings());
                encodings_arr.push(format!("{encodings:?}"));
                index_page_offset_arr.push(column.index_page_offset());
                dictionary_page_offset_arr.push(column.dictionary_page_offset());
                data_page_offset_arr.push(column.data_page_offset());
                total_compressed_size_arr.push(column.compressed_size());
                total_uncompressed_size_arr.push(column.uncompressed_size());
                file_size_arr.push(file.size);
                all_dictionary_encoded_arr.push(all_dictionary_encoded(column));
            }
        }
    }

    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(filename_arr)),
            Arc::new(Int64Array::from(row_group_id_arr)),
            Arc::new(Int64Array::from(row_group_num_rows_arr)),
            Arc::new(Int64Array::from(row_group_num_columns_arr)),
            Arc::new(Int64Array::from(row_group_bytes_arr)),
            Arc::new(Int64Array::from(column_id_arr)),
            Arc::new(Int64Array::from(file_offset_arr)),
            Arc::new(Int64Array::from(num_values_arr)),
            Arc::new(StringArray::from(path_in_schema_arr)),
            Arc::new(StringArray::from(type_arr)),
            Arc::new(StringArray::from(stats_min_arr)),
            Arc::new(StringArray::from(stats_max_arr)),
            Arc::new(Int64Array::from(stats_null_count_arr)),
            Arc::new(Int64Array::from(stats_distinct_count_arr)),
            Arc::new(StringArray::from(stats_min_value_arr)),
            Arc::new(StringArray::from(stats_max_value_arr)),
            Arc::new(StringArray::from(compression_arr)),
            Arc::new(StringArray::from(encodings_arr)),
            Arc::new(Int64Array::from(index_page_offset_arr)),
            Arc::new(Int64Array::from(dictionary_page_offset_arr)),
            Arc::new(Int64Array::from(data_page_offset_arr)),
            Arc::new(Int64Array::from(total_compressed_size_arr)),
            Arc::new(Int64Array::from(total_uncompressed_size_arr)),
            Arc::new(UInt64Array::from(file_size_arr)),
            Arc::new(BooleanArray::from(stats_min_exact_arr)),
            Arc::new(BooleanArray::from(stats_max_exact_arr)),
            Arc::new(BooleanArray::from(all_dictionary_encoded_arr)),
        ],
    )?)
}

// ---------------------------------------------------------------------------------------------------------------------------------
// parquet_dictionary
// ---------------------------------------------------------------------------------------------------------------------------------

#[derive(Debug)]
struct ParquetDictionaryFunction;

fn dictionary_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("filename", DataType::Utf8, false),
        Field::new("row_group_id", DataType::Int64, false),
        Field::new("row_group_num_rows", DataType::Int64, false),
        // Null when the chunk has no dictionary page: complete is then false
        Field::new("value", DataType::Utf8, true),
        // Whether the chunk's dictionary holds all its values (every data page dictionary encoded)
        Field::new("complete", DataType::Boolean, false),
    ]))
}

impl TableFunctionImpl for ParquetDictionaryFunction {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let exprs = args.exprs();
        if exprs.len() != 2 {
            return plan_err!("parquet_dictionary takes two arguments: a file, a directory or a glob, and a column");
        }
        let location = string_argument("parquet_dictionary", exprs, 0, "location")?;
        let column = string_argument("parquet_dictionary", exprs, 1, "column")?;
        let schema = dictionary_schema();
        Ok(Arc::new(ComputedTable { schema, computed: Computed::Dictionary { location, column } }))
    }
}

/// The bytes of one range of a file, seen at their offsets in the file: what a page reader needs to read the pages in it.
struct FileRange {
    start: u64,
    bytes: Bytes,
}

impl Length for FileRange {
    fn len(&self) -> u64 {
        self.start + self.bytes.len() as u64
    }
}

#[allow(clippy::cast_possible_truncation)] // offsets into the bytes read, checked against their length
impl ChunkReader for FileRange {
    type T = bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> datafusion::parquet::errors::Result<Self::T> {
        let from = start.checked_sub(self.start).filter(|from| *from <= self.bytes.len() as u64).ok_or_else(|| {
            datafusion::parquet::errors::ParquetError::General(format!("offset {start} outside the range read from {}", self.start))
        })?;
        Ok(self.bytes.slice(from as usize..).reader())
    }

    fn get_bytes(&self, start: u64, length: usize) -> datafusion::parquet::errors::Result<Bytes> {
        let from = start.checked_sub(self.start).map(|from| from as usize).filter(|from| from + length <= self.bytes.len()).ok_or_else(|| {
            datafusion::parquet::errors::ParquetError::General(format!(
                "{length} bytes at {start} outside the range read from {} ({} bytes)",
                self.start,
                self.bytes.len()
            ))
        })?;
        Ok(self.bytes.slice(from..from + length))
    }
}

/// A chunk's dictionary values: its dictionary page only, read and decompressed, its PLAIN byte arrays decoded.
async fn read_dictionary(store: &dyn ObjectStore, file: &ObjectMeta, column: &ColumnChunkMetaData, num_rows: i64) -> Result<Vec<String>> {
    let Some(start) = column.dictionary_page_offset() else {
        return Ok(Vec::new());
    };
    let end = column.data_page_offset();
    if end <= start {
        return Err(DataFusionError::Execution(format!(
            "{}: column {} has its dictionary page at {start}, after its first data page at {end}",
            file.location,
            column.column_path()
        )));
    }
    let invalid = |what: &str, value: i64| DataFusionError::Execution(format!("{}: column {}: invalid {what} {value}", file.location, column.column_path()));
    let (start, end) = (u64::try_from(start).map_err(|_| invalid("dictionary page offset", start))?, u64::try_from(end).map_err(|_| invalid("data page offset", end))?);
    let num_rows = usize::try_from(num_rows).map_err(|_| invalid("row count", num_rows))?;
    let bytes = store.get_range(&file.location, start..end).await?;
    let range = Arc::new(FileRange { start, bytes });
    let mut pages = SerializedPageReader::new(range, column, num_rows, None)?;
    let page = pages.get_next_page()?;
    let Some(Page::DictionaryPage { buf, num_values, encoding, .. }) = page else {
        return Err(DataFusionError::Execution(format!(
            "{}: column {}: no dictionary page at {start}",
            file.location,
            column.column_path()
        )));
    };
    if encoding != Encoding::PLAIN && encoding != Encoding::PLAIN_DICTIONARY {
        return Err(DataFusionError::NotImplemented(format!("dictionary page encoded {encoding}")));
    }

    // PLAIN byte arrays: a 4-byte little-endian length, then the bytes
    let mut values = Vec::with_capacity(num_values as usize);
    let mut data = buf.as_ref();
    for _ in 0..num_values {
        if data.len() < 4 {
            return Err(DataFusionError::Execution(format!("{}: truncated dictionary page", file.location)));
        }
        let length = u32::from_le_bytes([data[0], data[1], data[2], data[3]]) as usize;
        if data.len() < 4 + length {
            return Err(DataFusionError::Execution(format!("{}: truncated dictionary page", file.location)));
        }
        values.push(String::from_utf8_lossy(&data[4..4 + length]).into_owned());
        data = &data[4 + length..];
    }
    Ok(values)
}

struct ChunkDictionary {
    filename: String,
    row_group_id: i64,
    row_group_num_rows: i64,
    values: Vec<String>,
    complete: bool,
}

#[allow(clippy::cast_possible_wrap)] // a footer's indices and counts fit in i64 (the CLI casts them alike)
async fn file_dictionaries(state: &dyn Session, store: &dyn ObjectStore, file: &ObjectMeta, column_name: &str) -> Result<Vec<ChunkDictionary>> {
    let metadata = footer(state, store, file).await?;
    let mut chunks = Vec::new();
    for (rg_index, rg) in metadata.row_groups().iter().enumerate() {
        let column = rg
            .columns()
            .iter()
            .find(|c| c.column_path().string() == column_name.trim_matches('"'))
            .ok_or_else(|| DataFusionError::Plan(format!("{}: no column {column_name}", file.location)))?;
        if column.column_type() != PhysicalType::BYTE_ARRAY {
            return plan_err!("parquet_dictionary reads string (BYTE_ARRAY) columns; {column_name} is {}", column.column_type());
        }
        let values = read_dictionary(store, file, column, rg.num_rows()).await?;
        let complete = !values.is_empty() && all_dictionary_encoded(column) == Some(true);
        chunks.push(ChunkDictionary {
            filename: file.location.to_string(),
            row_group_id: rg_index as i64,
            row_group_num_rows: rg.num_rows(),
            values,
            complete,
        });
    }
    Ok(chunks)
}

async fn dictionary_batch(state: &dyn Session, location: &str, column: &str, schema: SchemaRef) -> Result<RecordBatch> {
    let (store, files) = list_files(state, location).await?;
    let concurrency = state.config_options().execution.meta_fetch_concurrency.get();
    let chunks: Vec<Vec<ChunkDictionary>> = futures::stream::iter(files)
        .map(|file| {
            let store = Arc::clone(&store);
            async move { file_dictionaries(state, store.as_ref(), &file, column).await }
        })
        .buffered(concurrency)
        .try_collect()
        .await?;

    let mut filename = StringBuilder::new();
    let mut row_group_id = Int64Builder::new();
    let mut row_group_num_rows = Int64Builder::new();
    let mut value = StringBuilder::new();
    let mut complete = BooleanBuilder::new();
    for chunk in chunks.iter().flatten() {
        if chunk.values.is_empty() {
            filename.append_value(&chunk.filename);
            row_group_id.append_value(chunk.row_group_id);
            row_group_num_rows.append_value(chunk.row_group_num_rows);
            value.append_null();
            complete.append_value(false);
        }
        for v in &chunk.values {
            filename.append_value(&chunk.filename);
            row_group_id.append_value(chunk.row_group_id);
            row_group_num_rows.append_value(chunk.row_group_num_rows);
            value.append_value(v);
            complete.append_value(chunk.complete);
        }
    }
    let columns: Vec<ArrayRef> = vec![
        Arc::new(filename.finish()),
        Arc::new(row_group_id.finish()),
        Arc::new(row_group_num_rows.finish()),
        Arc::new(value.finish()),
        Arc::new(complete.finish()),
    ];
    Ok(RecordBatch::try_new(schema, columns)?)
}

// ---------------------------------------------------------------------------------------------------------------------------------
// parquet_schema
// ---------------------------------------------------------------------------------------------------------------------------------

#[derive(Debug)]
struct ParquetSchemaFunction;

fn schema_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("filename", DataType::Utf8, false),
        Field::new("created_by", DataType::Utf8, true),
        Field::new("column_id", DataType::Int64, false),
        Field::new("path_in_schema", DataType::Utf8, false),
        Field::new("physical_type", DataType::Utf8, false),
        // FIXED_LEN_BYTE_ARRAY only
        Field::new("type_length", DataType::Int32, true),
        // As parquet's schema printer writes them: STRING, TIMESTAMP(NANOS,true), DECIMAL(18,6), INTEGER(8,false)...
        Field::new("logical_type", DataType::Utf8, true),
        Field::new("converted_type", DataType::Utf8, true),
        // Decimals only
        Field::new("precision", DataType::Int32, true),
        Field::new("scale", DataType::Int32, true),
        Field::new("repetition", DataType::Utf8, false),
        Field::new("max_definition_level", DataType::Int32, false),
        Field::new("max_repetition_level", DataType::Int32, false),
        Field::new("field_id", DataType::Int32, true),
        Field::new("sort_order", DataType::Utf8, false),
        // The top-level field's Arrow type: the file's own (from its embedded Arrow schema, else from the parquet types), then the
        // table's (after the session's binary_as_string and schema_force_view_types). Null for the leaves of nested columns.
        Field::new("arrow_type", DataType::Utf8, true),
        Field::new("table_type", DataType::Utf8, true),
        Field::new("nullable", DataType::Boolean, true),
    ]))
}

impl TableFunctionImpl for ParquetSchemaFunction {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        let exprs = args.exprs();
        if exprs.len() != 1 {
            return plan_err!("parquet_schema takes one argument: a file, a directory or a glob");
        }
        let location = string_argument("parquet_schema", exprs, 0, "location")?;
        Ok(Arc::new(ComputedTable { schema: schema_schema(), computed: Computed::Schema { location } }))
    }
}

fn time_unit(unit: TimeUnit) -> &'static str {
    match unit {
        TimeUnit::MILLIS => "MILLIS",
        TimeUnit::MICROS => "MICROS",
        TimeUnit::NANOS => "NANOS",
    }
}

// As parquet's schema printer (parquet 59, schema/printer.rs, print_logical_and_converted, Apache-2.0) writes a logical type
fn logical_type_text(logical_type: &LogicalType) -> String {
    match logical_type {
        LogicalType::Integer(IntType { bit_width, is_signed }) => format!("INTEGER({bit_width},{is_signed})"),
        LogicalType::Decimal(DecimalType { scale, precision }) => format!("DECIMAL({precision},{scale})"),
        LogicalType::Timestamp(t) => format!("TIMESTAMP({},{})", time_unit(t.unit), t.is_adjusted_to_u_t_c),
        LogicalType::Time(t) => format!("TIME({},{})", time_unit(t.unit), t.is_adjusted_to_u_t_c),
        LogicalType::Date => "DATE".to_string(),
        LogicalType::Bson => "BSON".to_string(),
        LogicalType::Json => "JSON".to_string(),
        LogicalType::String => "STRING".to_string(),
        LogicalType::Uuid => "UUID".to_string(),
        LogicalType::Enum => "ENUM".to_string(),
        LogicalType::List => "LIST".to_string(),
        LogicalType::Map => "MAP".to_string(),
        LogicalType::Float16 => "FLOAT16".to_string(),
        LogicalType::Unknown => "UNKNOWN".to_string(),
        other => format!("{other:?}"),
    }
}

#[allow(clippy::cast_possible_wrap)] // a footer's indices and counts fit in i64 (the CLI casts them alike)
async fn schema_batch(state: &dyn Session, location: &str, schema: SchemaRef) -> Result<RecordBatch> {
    let footers = footers(state, location).await?;
    let parquet = &state.config_options().execution.parquet;

    let mut filename = StringBuilder::new();
    let mut created_by = StringBuilder::new();
    let mut column_id = Int64Builder::new();
    let mut path_in_schema = StringBuilder::new();
    let mut physical_type = StringBuilder::new();
    let mut type_length = Int32Builder::new();
    let mut logical_type = StringBuilder::new();
    let mut converted_type = StringBuilder::new();
    let mut precision = Int32Builder::new();
    let mut scale = Int32Builder::new();
    let mut repetition = StringBuilder::new();
    let mut max_definition_level = Int32Builder::new();
    let mut max_repetition_level = Int32Builder::new();
    let mut field_id = Int32Builder::new();
    let mut sort_order = StringBuilder::new();
    let mut arrow_type = StringBuilder::new();
    let mut table_type = StringBuilder::new();
    let mut nullable = BooleanBuilder::new();
    for (file, metadata) in &footers {
        let file_metadata = metadata.file_metadata();
        let descr = file_metadata.schema_descr();
        let arrow = parquet_to_arrow_schema(descr, file_metadata.key_value_metadata())?;
        let table = if parquet.binary_as_string { transform_binary_to_string(&arrow) } else { arrow.clone() };
        let table = if parquet.schema_force_view_types { transform_schema_to_view(&table) } else { table };
        for (index, column) in descr.columns().iter().enumerate() {
            filename.append_value(&file.location);
            created_by.append_option(file_metadata.created_by());
            column_id.append_value(index as i64);
            path_in_schema.append_value(column.path().string());
            physical_type.append_value(column.physical_type().to_string());
            type_length.append_option((column.physical_type() == PhysicalType::FIXED_LEN_BYTE_ARRAY).then(|| column.type_length()));
            logical_type.append_option(column.logical_type_ref().map(logical_type_text));
            let converted = column.converted_type();
            converted_type.append_option((converted != ConvertedType::NONE).then(|| converted.to_string()));
            let decimal = converted == ConvertedType::DECIMAL || matches!(column.logical_type_ref(), Some(LogicalType::Decimal(_)));
            precision.append_option(decimal.then(|| column.type_precision()));
            scale.append_option(decimal.then(|| column.type_scale()));
            let info = column.self_type().get_basic_info();
            repetition.append_value(if info.has_repetition() { info.repetition().to_string() } else { "REQUIRED".to_string() });
            max_definition_level.append_value(i32::from(column.max_def_level()));
            max_repetition_level.append_value(i32::from(column.max_rep_level()));
            field_id.append_option(info.has_id().then(|| info.id()));
            sort_order.append_value(format!("{:?}", column.sort_order()));
            let parts = column.path().parts();
            let top = |schema: &Schema| (parts.len() == 1).then(|| schema.field_with_name(&parts[0]).ok()).flatten().cloned();
            if let (Some(a), Some(t)) = (top(&arrow), top(&table)) {
                arrow_type.append_value(a.data_type().to_string());
                table_type.append_value(t.data_type().to_string());
                nullable.append_value(t.is_nullable());
            } else {
                arrow_type.append_null();
                table_type.append_null();
                nullable.append_null();
            }
        }
    }
    let columns: Vec<ArrayRef> = vec![
        Arc::new(filename.finish()),
        Arc::new(created_by.finish()),
        Arc::new(column_id.finish()),
        Arc::new(path_in_schema.finish()),
        Arc::new(physical_type.finish()),
        Arc::new(type_length.finish()),
        Arc::new(logical_type.finish()),
        Arc::new(converted_type.finish()),
        Arc::new(precision.finish()),
        Arc::new(scale.finish()),
        Arc::new(repetition.finish()),
        Arc::new(max_definition_level.finish()),
        Arc::new(max_repetition_level.finish()),
        Arc::new(field_id.finish()),
        Arc::new(sort_order.finish()),
        Arc::new(arrow_type.finish()),
        Arc::new(table_type.finish()),
        Arc::new(nullable.finish()),
    ];
    Ok(RecordBatch::try_new(schema, columns)?)
}
