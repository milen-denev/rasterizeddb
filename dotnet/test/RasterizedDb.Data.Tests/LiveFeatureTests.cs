namespace RasterizedDb.Data.Tests;

/// <summary>What server 1.2.1 added, through the driver (see <see cref="ServerFixture"/>).</summary>
[Collection("server")]
public class LiveFeatureTests(ServerFixture servers)
{
    private static int _table;

    private static string Table(string name) => $"{name}_f{Interlocked.Increment(ref _table)}";

    private async Task<RasterizedDbConnection?> Open()
    {
        if (servers.Trust() is not { } connectionString)
        {
            return null;
        }

        var connection = new RasterizedDbConnection(connectionString);
        await connection.OpenAsync();
        return connection;
    }

    private static async Task Run(RasterizedDbConnection connection, string sql, RasterizedDbTransaction? transaction = null)
    {
        await using var command = new RasterizedDbCommand(sql, connection) { ResultFormat = RasterizedDbResultFormat.Binary, Transaction = transaction };
        await command.ExecuteNonQueryAsync();
    }

    [Fact]
    public async Task Vectors_round_trip_in_both_formats_and_an_hnsw_index_is_created()
    {
        await using var connection = await Open();
        if (connection is null)
        {
            return;
        }

        var table = Table("items");
        await Run(connection, $"CREATE TABLE {table} (id BIGINT PRIMARY KEY, embedding VECTOR(3))");
        await using (var insert = new RasterizedDbCommand($"INSERT INTO {table} VALUES ($1, $2)", connection))
        {
            insert.Parameters.AddWithValue(1L);
            insert.Parameters.AddWithValue(new RasterizedDbVector([1f, 2f, 3f]));
            await insert.ExecuteNonQueryAsync();
        }

        await Run(connection, $"INSERT INTO {table} VALUES (2, '[4,5,6]')");
        await connection.Admin.CreateIndexAsync(new RasterizedDbIndex(table, "embedding").Hnsw(RasterizedDbVectorOps.L2));

        foreach (var format in new[] { RasterizedDbResultFormat.Binary, RasterizedDbResultFormat.Text })
        {
            await using var select = new RasterizedDbCommand($"SELECT id, embedding FROM {table} ORDER BY embedding <-> $1 LIMIT 1", connection) { ResultFormat = format };
            select.Parameters.AddWithValue(new RasterizedDbVector([3.9f, 5f, 6f]));
            await using var reader = await select.ExecuteReaderAsync();
            Assert.True(await reader.ReadAsync());
            Assert.Equal(2L, reader.GetInt64(0));
            Assert.Equal(new RasterizedDbVector([4f, 5f, 6f]), reader.GetFieldValue<RasterizedDbVector>(1));
        }
    }

    [Fact]
    public async Task Verification_and_deferred_keys()
    {
        await using var connection = await Open();
        if (connection is null)
        {
            return;
        }

        var table = Table("emp");
        await Run(connection, $"CREATE TABLE {table} (id BIGINT PRIMARY KEY, manager BIGINT REFERENCES {table} (id) DEFERRABLE)");
        await using (var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.Unspecified, readOnly: false))
        {
            await transaction.DeferConstraintsAsync();
            await Run(connection, $"INSERT INTO {table} VALUES (1, 2)", transaction);
            await Run(connection, $"INSERT INTO {table} VALUES (2, 1)", transaction);
            await transaction.CommitAsync();
        }

        var report = await connection.Admin.VerifyTableAsync(table);
        Assert.True(report.Ok, report.ToString());
        Assert.Equal(2, report.RowsDecoded);
        Assert.Contains(await connection.Admin.VerifyDatabaseAsync(), r => r.Table == table && r.Ok);
    }

    [Fact]
    public async Task A_logical_slot_hands_out_committed_changes()
    {
        await using var connection = await Open();
        if (connection is null)
        {
            return;
        }

        var table = Table("orders");
        var slot = Table("feed");
        await Run(connection, $"CREATE TABLE {table} (id BIGINT PRIMARY KEY, total BIGINT)");
        await connection.Admin.CreatePublicationAsync(slot + "_pub", [table]);
        await connection.Admin.CreateLogicalSlotAsync(slot);
        try
        {
            await Run(connection, $"INSERT INTO {table} VALUES (7, 100)");
            var changes = await connection.Admin.SlotChangesAsync(slot);
            Assert.Contains(changes, c => c.Data.Contains("INSERT") && c.Data.Contains(table));
            Assert.Empty(await connection.Admin.SlotChangesAsync(slot));
        }
        finally
        {
            await connection.Admin.DropLogicalSlotAsync(slot);
            await connection.Admin.DropPublicationAsync(slot + "_pub");
        }
    }

    [Fact]
    public async Task A_crdb_file_carries_rows_out_of_a_table_and_into_another()
    {
        await using var connection = await Open();
        if (connection is null)
        {
            return;
        }

        var from = Table("spool");
        var into = Table("kept");
        var path = Path.Combine(Path.GetTempPath(), $"{from}.crdb");
        await Run(connection, $"CREATE TABLE {from} (id BIGINT NOT NULL, dev UUID, note TEXT) USING column_only");
        await Run(connection, $"INSERT INTO {from} SELECT i, md5(i::text)::uuid, 'n' || (i % 50) FROM generate_series(1, 30000) i");
        await Run(connection, $"CREATE TABLE {into} (id BIGINT NOT NULL, dev UUID, note TEXT, site TEXT, taken_at TIMESTAMPTZ) USING column_only");
        try
        {
            var id = Guid.NewGuid();
            var written = await connection.Admin.ExportCrdbAsync(from, path, new RasterizedDbCrdbExport { Drain = true, Meta = new byte[] { 1, 2, 3 }, FileId = id });
            Assert.Equal(30000, written.Rows);
            Assert.Equal(new FileInfo(path).Length, written.Bytes);
            Assert.Equal(id, written.FileId);
            Assert.False(File.Exists(path + ".part"));

            // The file holds the only copy of the rows: another drain leaves it, and the table, alone.
            await Run(connection, $"INSERT INTO {from} VALUES (1, NULL, 'later')");
            var before = await File.ReadAllBytesAsync(path);
            await Assert.ThrowsAsync<IOException>(() => connection.Admin.ExportCrdbAsync(from, path, new RasterizedDbCrdbExport { Drain = true }));
            Assert.Equal(before, await File.ReadAllBytesAsync(path));
            await using (var kept = new RasterizedDbCommand($"SELECT count(*) FROM {from}", connection))
            {
                Assert.Equal(1L, await kept.ExecuteScalarAsync());
            }

            await Run(connection, $"DELETE FROM {from}");
            await using (var left = new RasterizedDbCommand($"SELECT count(*) FROM {from}", connection))
            {
                Assert.Equal(0L, Convert.ToInt64(await left.ExecuteScalarAsync()));
            }

            var info = RasterizedDbCrdbFile.Info(path);
            Assert.Equal((id, 30000L, from), (info.FileId, info.Rows, info.Table));
            Assert.Equal(new byte[] { 1, 2, 3 }, info.Meta);
            Assert.Equal(["id", "dev", "note"], info.Columns.Select(c => c.Name));
            Assert.Equal(written.Sha256, RasterizedDbCrdbFile.Verify(path));

            var options = new RasterizedDbCrdbImport { Once = true }.Set("site", "north").SetNow("taken_at");
            var taken = await connection.Admin.ImportCrdbAsync(into, path, options);
            Assert.Equal((30000L, false), (taken.Rows, taken.Repeat));
            var again = connection.Admin.ImportCrdb(into, path, options);
            Assert.Equal((0L, true), (again.Rows, again.Repeat));
            await using var check = new RasterizedDbCommand($"SELECT count(*), sum(id), count(DISTINCT site), count(taken_at) FROM {into}", connection);
            await using var reader = await check.ExecuteReaderAsync();
            Assert.True(reader.Read());
            Assert.Equal((30000L, 450015000L, 1L, 30000L), (Convert.ToInt64(reader.GetValue(0)), Convert.ToInt64(reader.GetValue(1)), Convert.ToInt64(reader.GetValue(2)), Convert.ToInt64(reader.GetValue(3))));
        }
        finally
        {
            File.Delete(path);
        }

        // A file that is not one is refused before anything is sent.
        var junk = Path.Combine(Path.GetTempPath(), $"{from}.junk");
        await File.WriteAllTextAsync(junk, "not a file of rows");
        try
        {
            await Assert.ThrowsAsync<InvalidDataException>(() => connection.Admin.ImportCrdbAsync(into, junk));
        }
        finally
        {
            File.Delete(junk);
        }
    }
}
