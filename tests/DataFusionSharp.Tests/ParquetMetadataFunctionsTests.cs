using Apache.Arrow;

namespace DataFusionSharp.Tests;

/// <summary>
/// parquet_metadata, parquet_dictionary and parquet_schema: a file's footer, its column dictionaries and its parquet types, which a query
/// on its rows cannot see.
/// </summary>
public sealed class ParquetMetadataFunctionsTests : IDisposable
{
    private readonly DataFusionRuntime _runtime = DataFusionRuntime.Create();

    public void Dispose() => _runtime.Dispose();

    /// <summary>
    /// Two files sorted by key, 4 rows per row group: a.parquet holds A1..A6 (2 row groups), b.parquet holds B1..B3 (1 row group).
    /// </summary>
    private static async Task<TempDirectory> WriteFilesAsync(SessionContext context, bool dictionary = true)
    {
        var dir = TempDirectory.Create();
        var options = $"'format.max_row_group_size' '4', 'format.dictionary_enabled' '{(dictionary ? "true" : "false")}'";
        foreach (var (name, values) in new[] { ("a", "('A1'),('A1'),('A2'),('A3'),('A4'),('A5'),('A6'),('A6')"), ("b", "('B1'),('B2'),('B3')") })
        {
            using var copy = await context.SqlAsync(
                $"COPY (SELECT column1 AS ric FROM (VALUES {values}) ORDER BY ric) TO '{Path.Combine(dir.Path, name + ".parquet")}' STORED AS PARQUET OPTIONS ({options})");
            await copy.CollectAsync();
        }
        return dir;
    }

    private static async Task<List<Dictionary<string, object?>>> RowsAsync(SessionContext context, string sql)
    {
        using var df = await context.SqlAsync(sql);
        using var result = await df.CollectAsync();
        var rows = new List<Dictionary<string, object?>>();
        foreach (var batch in result.Batches)
        {
            for (var i = 0; i < batch.Length; i++)
            {
                var row = new Dictionary<string, object?>();
                for (var c = 0; c < batch.ColumnCount; c++)
                {
                    row[batch.Schema.GetFieldByIndex(c).Name] = batch.Column(c) switch
                    {
                        StringArray s => s.GetString(i),
                        StringViewArray v => v.GetString(i),
                        Int64Array l => l.GetValue(i),
                        Int32Array n => n.GetValue(i),
                        UInt64Array u => u.GetValue(i),
                        BooleanArray b => b.GetValue(i),
                        var a => a.GetType().Name
                    };
                }
                rows.Add(row);
            }
        }
        return rows;
    }

    [Fact]
    public async Task ParquetMetadata_HasTheCliColumnsFirst()
    {
        using var context = _runtime.CreateSessionContext();
        using var dir = await WriteFilesAsync(context);

        using var df = await context.SqlAsync($"SELECT * FROM parquet_metadata('{dir.Path}/')");
        var schema = df.GetSchema();
        var names = Enumerable.Range(0, schema.FieldsList.Count).Select(i => schema.GetFieldByIndex(i).Name).ToArray();

        // datafusion-cli's 23 columns, in its order, then ours
        Assert.Equal(new string[]
        {
            "filename", "row_group_id", "row_group_num_rows", "row_group_num_columns", "row_group_bytes", "column_id", "file_offset", "num_values",
            "path_in_schema", "type", "stats_min", "stats_max", "stats_null_count", "stats_distinct_count", "stats_min_value", "stats_max_value",
            "compression", "encodings", "index_page_offset", "dictionary_page_offset", "data_page_offset", "total_compressed_size",
            "total_uncompressed_size", "file_size", "stats_min_exact", "stats_max_exact", "all_dictionary_encoded"
        }, names);
    }

    [Fact]
    public async Task ParquetMetadata_ReadsEveryFileOfADirectory_RowGroupsAndStatistics()
    {
        using var context = _runtime.CreateSessionContext();
        using var dir = await WriteFilesAsync(context);

        var rows = await RowsAsync(context,
            $"SELECT filename, row_group_id, row_group_num_rows, stats_min_value, stats_max_value, all_dictionary_encoded FROM parquet_metadata('{dir.Path}/') ORDER BY filename, row_group_id");

        Assert.Equal(3, rows.Count);
        Assert.EndsWith("a.parquet", (string)rows[0]["filename"]!, StringComparison.Ordinal);
        Assert.Equal((0L, 4L, "A1", "A3"), ((long)rows[0]["row_group_id"]!, (long)rows[0]["row_group_num_rows"]!, rows[0]["stats_min_value"], rows[0]["stats_max_value"]));
        Assert.Equal((1L, 4L, "A4", "A6"), ((long)rows[1]["row_group_id"]!, (long)rows[1]["row_group_num_rows"]!, rows[1]["stats_min_value"], rows[1]["stats_max_value"]));
        Assert.EndsWith("b.parquet", (string)rows[2]["filename"]!, StringComparison.Ordinal);
        Assert.Equal((0L, 3L, "B1", "B3"), ((long)rows[2]["row_group_id"]!, (long)rows[2]["row_group_num_rows"]!, rows[2]["stats_min_value"], rows[2]["stats_max_value"]));
        Assert.All(rows, row => Assert.Equal(true, row["all_dictionary_encoded"]));
    }

    [Fact]
    public async Task ParquetDictionary_GivesEachChunksDistinctValues_Complete()
    {
        using var context = _runtime.CreateSessionContext();
        using var dir = await WriteFilesAsync(context);

        var rows = await RowsAsync(context,
            $"SELECT row_group_id, value, complete FROM parquet_dictionary('{dir.Path}/', 'ric') ORDER BY filename, row_group_id, value");

        Assert.Equal(new[] { "A1", "A2", "A3", "A4", "A5", "A6", "B1", "B2", "B3" }, rows.Select(r => (string)r["value"]!).ToArray());
        Assert.Equal(new long[] { 0, 0, 0, 1, 1, 1, 0, 0, 0 }, rows.Select(r => (long)r["row_group_id"]!).ToArray());
        Assert.All(rows, row => Assert.Equal(true, row["complete"]));
    }

    [Fact]
    public async Task ParquetDictionary_SameValuesAsSelectDistinct()
    {
        using var context = _runtime.CreateSessionContext();
        using var dir = await WriteFilesAsync(context);
        await context.RegisterParquetAsync("t", dir.Path + "/");

        var fromRows = (await RowsAsync(context, "SELECT DISTINCT ric FROM t ORDER BY ric")).Select(r => (string)r["ric"]!).ToArray();
        var fromDictionaries = (await RowsAsync(context, $"SELECT DISTINCT value FROM parquet_dictionary('{dir.Path}/', 'ric') ORDER BY value"))
            .Select(r => (string)r["value"]!).ToArray();

        Assert.Equal(fromRows, fromDictionaries);
    }

    [Fact]
    public async Task ParquetDictionary_WithoutDictionary_FlagsTheChunkIncomplete()
    {
        using var context = _runtime.CreateSessionContext();
        using var dir = await WriteFilesAsync(context, dictionary: false);

        var rows = await RowsAsync(context, $"SELECT value, complete FROM parquet_dictionary('{dir.Path}/', 'ric')");

        // One row per chunk, no value, not complete: the caller reads the column instead
        Assert.Equal(3, rows.Count);
        Assert.All(rows, row =>
        {
            Assert.Null(row["value"]);
            Assert.Equal(false, row["complete"]);
        });
    }

    [Fact]
    public async Task ParquetDictionary_ReadsThroughTheSessionsObjectStore()
    {
        using var context = _runtime.CreateSessionContext();
        using var dir = await WriteFilesAsync(context);
        using var store = _runtime.CreateInMemoryStore();
        await store.PutAsync("day/a.parquet", await File.ReadAllBytesAsync(Path.Combine(dir.Path, "a.parquet")));
        context.RegisterInMemoryObjectStore("memory://", store);

        var rows = await RowsAsync(context, "SELECT DISTINCT value FROM parquet_dictionary('memory:///day/', 'ric') ORDER BY value");

        Assert.Equal(new[] { "A1", "A2", "A3", "A4", "A5", "A6" }, rows.Select(r => (string)r["value"]!).ToArray());
    }

    [Fact]
    public async Task ParquetDictionary_UnknownColumn_Fails()
    {
        using var context = _runtime.CreateSessionContext();
        using var dir = await WriteFilesAsync(context);

        await Assert.ThrowsAnyAsync<Exception>(async () => await RowsAsync(context, $"SELECT * FROM parquet_dictionary('{dir.Path}/', 'nope')"));
    }

    /// <summary>
    /// One file of typed columns: a string, a UTC nanosecond timestamp, a decimal, an unsigned byte and a 64-bit integer.
    /// </summary>
    private static async Task<TempDirectory> WriteTypedFileAsync(SessionContext context, string name = "typed", string qtyType = "BIGINT")
    {
        var dir = TempDirectory.Create();
        using var copy = await context.SqlAsync(
            "COPY (SELECT 'A1' AS ric, arrow_cast(1, 'Timestamp(Nanosecond, Some(\"UTC\"))') AS ts, CAST(1.5 AS DECIMAL(18,6)) AS price, " +
            $"arrow_cast(7, 'UInt8') AS flags, CAST(3 AS {qtyType}) AS qty) TO '{Path.Combine(dir.Path, name + ".parquet")}' STORED AS PARQUET");
        await copy.CollectAsync();
        return dir;
    }

    [Fact]
    public async Task ParquetSchema_GivesTheParquetTypesOfEachColumn()
    {
        using var context = _runtime.CreateSessionContext();
        using var dir = await WriteTypedFileAsync(context);

        var rows = (await RowsAsync(context,
                $"SELECT path_in_schema, physical_type, logical_type, converted_type, precision, scale, repetition, table_type FROM parquet_schema('{dir.Path}/') ORDER BY column_id"))
            .ToDictionary(r => (string)r["path_in_schema"]!);

        Assert.Equal(("BYTE_ARRAY", "STRING"), (rows["ric"]["physical_type"], rows["ric"]["logical_type"]));
        Assert.Equal(("INT64", "TIMESTAMP(NANOS,true)"), (rows["ts"]["physical_type"], rows["ts"]["logical_type"]));
        Assert.Equal(("INT64", "DECIMAL(18,6)", 18, 6), (rows["price"]["physical_type"], rows["price"]["logical_type"], rows["price"]["precision"], rows["price"]["scale"]));
        // An unsigned byte is an INT32 in parquet: only the logical type says it is 8 bits, unsigned
        Assert.Equal(("INT32", "INTEGER(8,false)", "UINT_8"), (rows["flags"]["physical_type"], rows["flags"]["logical_type"], rows["flags"]["converted_type"]));
        Assert.Equal(("INT64", null), (rows["qty"]["physical_type"], rows["qty"]["logical_type"]));
        // Literals are not nullable: DataFusion writes them REQUIRED
        Assert.All(rows.Values, row => Assert.Equal("REQUIRED", row["repetition"]));
        Assert.Null(rows["ric"]["precision"]);
    }

    [Fact]
    public async Task ParquetSchema_TableTypeIsWhatDescribeShows()
    {
        using var context = _runtime.CreateSessionContext();
        using var dir = await WriteTypedFileAsync(context);
        await context.RegisterParquetAsync("t", dir.Path + "/");

        var described = (await RowsAsync(context, "DESCRIBE t")).ToDictionary(r => (string)r["column_name"]!, r => (string)r["data_type"]!);
        var fromSchema = (await RowsAsync(context, $"SELECT path_in_schema, table_type FROM parquet_schema('{dir.Path}/')"))
            .ToDictionary(r => (string)r["path_in_schema"]!, r => (string)r["table_type"]!);

        Assert.Equal(described, fromSchema);
        // Utf8View in the table (schema_force_view_types), whatever the file's own Arrow type
        Assert.Equal("Utf8View", fromSchema["ric"]);
    }

    [Fact]
    public async Task ParquetSchema_ShowsFilesThatDisagree()
    {
        using var context = _runtime.CreateSessionContext();
        using var a = await WriteTypedFileAsync(context, "a", "BIGINT");
        using var b = await WriteTypedFileAsync(context, "b", "INT");
        File.Copy(Path.Combine(b.Path, "b.parquet"), Path.Combine(a.Path, "b.parquet"));

        var rows = await RowsAsync(context,
            $"SELECT filename, physical_type FROM parquet_schema('{a.Path}/') WHERE path_in_schema = 'qty' ORDER BY filename");

        Assert.Equal(new[] { "INT64", "INT32" }, rows.Select(r => (string)r["physical_type"]!).ToArray());
    }
}
