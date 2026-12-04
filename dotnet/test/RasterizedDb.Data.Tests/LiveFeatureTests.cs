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
}
