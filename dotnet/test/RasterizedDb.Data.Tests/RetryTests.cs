using System.Buffers.Binary;
using System.Net.Sockets;
using System.Text;

namespace RasterizedDb.Data.Tests;

/// <summary>
/// What becomes of a statement when the server is replaced: one that certainly did not leave goes out on
/// another connection, one that was sent is never sent again, and the error says which it was.
/// </summary>
public sealed class RetryTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(20);

    /// <summary>A server that speaks as much of the protocol as these tests need, over a unix socket.</summary>
    private sealed class FakeServer : IAsyncDisposable
    {
        private readonly string _path = Path.Combine(Path.GetTempPath(), $"rdbt-{Guid.NewGuid():N}.sock");
        private readonly Socket _listener = new(AddressFamily.Unix, SocketType.Stream, ProtocolType.Unspecified);
        private readonly List<Socket> _open = [];

        /// <summary>The statements that arrived, each with the number of its connection (from 1).</summary>
        public readonly List<(int Connection, string Text)> Seen = [];

        /// <summary>The answer to a statement, or null to close the connection instead of answering.</summary>
        public Func<string, byte[]?> Answer = _ => Done("SELECT 0");

        public int Connections;

        public FakeServer()
        {
            _listener.Bind(new UnixDomainSocketEndPoint(_path));
            _listener.Listen(16);
            _ = Task.Run(Accept);
        }

        public string ConnectionString(string more = "") => $"Socket={_path};Notices=false;Timeout=5;Command Timeout=5;{more}";

        public string[] Statements(string like)
        {
            lock (Seen)
            {
                return Seen.Where(s => s.Text.Contains(like)).Select(s => $"{s.Connection}:{like}").ToArray();
            }
        }

        /// <summary>Closes every connection, as a server that ends does; it goes on accepting others.</summary>
        public async Task CloseAll()
        {
            lock (_open)
            {
                foreach (var socket in _open)
                {
                    socket.Dispose();
                }

                _open.Clear();
            }

            await Task.Delay(50);
        }

        private async Task Accept()
        {
            try
            {
                while (true)
                {
                    var socket = await _listener.AcceptAsync();
                    lock (_open)
                    {
                        _open.Add(socket);
                    }

                    var number = Interlocked.Increment(ref Connections);
                    _ = Task.Run(() => Serve(socket, number));
                }
            }
            catch (Exception)
            {
                // Disposed.
            }
        }

        private async Task Serve(Socket socket, int number)
        {
            try
            {
                await using var stream = new NetworkStream(socket, ownsSocket: true);
                var protocol = new byte[8];
                await stream.ReadExactlyAsync(protocol);
                var tagged = protocol[7] == (byte)'2';
                var header = new byte[tagged ? 9 : 4];
                while (true)
                {
                    await stream.ReadExactlyAsync(header);
                    var body = new byte[BinaryPrimitives.ReadInt32LittleEndian(header)];
                    await stream.ReadExactlyAsync(body);
                    var text = Encoding.UTF8.GetString(body);
                    lock (Seen)
                    {
                        Seen.Add((number, text));
                    }

                    if (Answer(text) is not { } answer)
                    {
                        return;
                    }

                    BinaryPrimitives.WriteInt32LittleEndian(header, answer.Length);
                    await stream.WriteAsync((byte[])[.. header, .. answer]);
                }
            }
            catch (Exception)
            {
                // The client, or the test, closed it.
            }
        }

        public async ValueTask DisposeAsync()
        {
            _listener.Dispose();
            await CloseAll();
            File.Delete(_path);
        }
    }

    private static byte[] Message(char kind, string body)
    {
        var bytes = Encoding.UTF8.GetBytes(body);
        var message = new byte[5 + bytes.Length];
        message[0] = (byte)kind;
        BinaryPrimitives.WriteInt32BigEndian(message.AsSpan(1), 4 + bytes.Length);
        bytes.CopyTo(message, 5);
        return message;
    }

    private static byte[] Done(string tag) => [4, .. Message('C', tag + "\0"), .. Message('Z', "I")];

    private static byte[] Gateway(string error) => [3, .. Encoding.UTF8.GetBytes(error)];

    /// <summary>The acknowledgement of a statement sent in the binary form, as BEGIN and COMMIT are.</summary>
    private static byte[]? Blocks(string text) => [0];

    private static async Task<RasterizedDbException> Fails(Func<Task> work) =>
        await Assert.ThrowsAsync<RasterizedDbException>(() => work().WaitAsync(Bound));

    [Fact]
    public async Task A_connection_closed_while_idle_is_replaced_before_the_statement_is_sent()
    {
        await using var server = new FakeServer();
        await using var source = new RasterizedDbDataSource(server.ConnectionString());
        await using var connection = await source.OpenConnectionAsync();
        await new RasterizedDbCommand("UPDATE one", connection).ExecuteNonQueryAsync().WaitAsync(Bound);
        await server.CloseAll();
        // On the connection held open, and then on one from the pool.
        await new RasterizedDbCommand("UPDATE two", connection).ExecuteNonQueryAsync().WaitAsync(Bound);
        await connection.CloseAsync();
        await server.CloseAll();
        await using var other = await source.OpenConnectionAsync();
        await new RasterizedDbCommand("UPDATE three", other).ExecuteNonQueryAsync().WaitAsync(Bound);

        Assert.Equal(["1:UPDATE one"], server.Statements("UPDATE one"));
        Assert.Equal(["2:UPDATE two"], server.Statements("UPDATE two"));
        Assert.Equal(["3:UPDATE three"], server.Statements("UPDATE three"));
    }

    [Fact]
    public async Task Without_the_look_the_statement_meets_the_closed_connection()
    {
        await using var server = new FakeServer();
        await using var source = new RasterizedDbDataSource(server.ConnectionString("Check Connection=false"));
        await using var connection = await source.OpenConnectionAsync();
        await new RasterizedDbCommand("UPDATE one", connection).ExecuteNonQueryAsync().WaitAsync(Bound);
        await server.CloseAll();
        var error = await Fails(() => new RasterizedDbCommand("UPDATE two", connection).ExecuteNonQueryAsync());
        Assert.Equal(RasterizedDbErrorKind.Transport, error.Kind);
        Assert.False(error.IsSafeToRetry);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_statement_that_was_sent_is_never_sent_again(bool shared)
    {
        await using var server = new FakeServer { Answer = _ => null };
        await using var source = new RasterizedDbDataSource(server.ConnectionString());
        RasterizedDbException error;
        if (shared)
        {
            error = await Fails(() => source.CreateCommand("UPDATE one").ExecuteNonQueryAsync());
        }
        else
        {
            await using var connection = await source.OpenConnectionAsync();
            error = await Fails(() => new RasterizedDbCommand("UPDATE one", connection).ExecuteNonQueryAsync());
        }

        Assert.False(error.IsSafeToRetry);
        Assert.Single(server.Statements("UPDATE one"));
    }

    [Fact]
    public async Task The_shared_connection_is_replaced_when_it_was_closed()
    {
        await using var server = new FakeServer();
        await using var source = new RasterizedDbDataSource(server.ConnectionString());
        await source.CreateCommand("UPDATE one").ExecuteNonQueryAsync().WaitAsync(Bound);
        await server.CloseAll();
        await source.CreateCommand("UPDATE two").ExecuteNonQueryAsync().WaitAsync(Bound);
        Assert.Equal(["2:UPDATE two"], server.Statements("UPDATE two"));
    }

    [Fact]
    public async Task No_connection_means_that_nothing_ran()
    {
        await using var source = new RasterizedDbDataSource($"Socket={Path.GetTempPath()}/rdbt-nobody-{Guid.NewGuid():N}.sock;Timeout=5");
        var error = await Fails(async () => await source.OpenConnectionAsync());
        Assert.Equal(RasterizedDbErrorKind.Transport, error.Kind);
        Assert.True(error.IsSafeToRetry);
    }

    [Fact]
    public async Task A_transaction_whose_connection_closed_before_its_commit_can_run_again()
    {
        await using var server = new FakeServer { Answer = Blocks };
        await using var source = new RasterizedDbDataSource(server.ConnectionString());
        await using var connection = await source.OpenConnectionAsync();
        var transaction = await connection.BeginTransactionAsync();
        await server.CloseAll();
        var error = await Fails(() => transaction.CommitAsync());
        Assert.Equal(RasterizedDbErrorKind.TransactionLost, error.Kind);
        Assert.False(error.CommitOutcomeUnknown);
        Assert.True(error.IsSafeToRetry);
        Assert.Empty(server.Statements("COMMIT"));
    }

    [Fact]
    public async Task A_commit_that_was_sent_and_not_answered_is_not_repeated()
    {
        await using var server = new FakeServer { Answer = text => text.Contains("COMMIT") ? null : Blocks(text) };
        await using var source = new RasterizedDbDataSource(server.ConnectionString());
        var runs = 0;
        var error = await Fails(() => source.ExecuteInTransactionAsync((_, _, _) =>
        {
            runs++;
            return Task.CompletedTask;
        }));
        Assert.True(error.CommitOutcomeUnknown);
        Assert.False(error.IsSafeToRetry);
        Assert.Equal(1, runs);
        Assert.Single(server.Statements("COMMIT"));
    }

    [Fact]
    public async Task A_transaction_lost_before_its_commit_is_run_again_by_the_helper()
    {
        await using var server = new FakeServer { Answer = Blocks };
        await using var source = new RasterizedDbDataSource(server.ConnectionString());
        var runs = 0;
        await source.ExecuteInTransactionAsync(async (_, _, _) =>
        {
            if (++runs == 1)
            {
                await server.CloseAll();
            }
        }).WaitAsync(Bound);
        Assert.Equal(2, runs);
        Assert.Single(server.Statements("COMMIT"));
    }

    /// <summary>Catches work done on another connection a second time because a later statement there was refused or lost.</summary>
    [Theory]
    [InlineData("refused", false)]
    [InlineData("refused", true)]
    [InlineData("conflict", false)]
    [InlineData("conflict", true)]
    [InlineData("lost", false)]
    [InlineData("nobody", false)]
    public async Task A_failure_on_another_connection_does_not_run_the_body_again(string how, bool shared)
    {
        await using var server = new FakeServer
        {
            Answer = text => text.Contains("NOTICES") ? [4, .. Message('S', "rdb.refusals\0exact\0"), .. Message('Z', "I")] : Blocks(text),
        };
        await using var away = new FakeServer
        {
            Answer = text =>
                text.Contains("NOTICES") ? [4, .. Message('S', "rdb.refusals\0exact\0"), .. Message('Z', "I")]
                : !text.Contains("UPDATE") ? Blocks(text)
                : Gateway(how == "conflict" ? "conflict (SQLSTATE 40001)" : "57P03: the shard is being replaced"),
        };
        await using var source = new RasterizedDbDataSource(server.ConnectionString("Notices=true"));
        await using var other = new RasterizedDbDataSource(how == "nobody"
            ? $"Socket={Path.GetTempPath()}/rdbt-nobody-{Guid.NewGuid():N}.sock;Timeout=5"
            : away.ConnectionString("Notices=true"));
        var runs = 0;
        var error = await Fails(() => source.ExecuteInTransactionAsync(async (_, _, token) =>
        {
            runs++;
            if (shared)
            {
                await other.CreateCommand("UPDATE one").ExecuteNonQueryAsync(token);
                return;
            }

            await using var connection = await other.OpenConnectionAsync(token);
            if (how == "lost")
            {
                await using var transaction = await connection.BeginTransactionAsync(token);
                await away.CloseAll();
                await transaction.CommitAsync(token);
            }

            await new RasterizedDbCommand("UPDATE one", connection).ExecuteNonQueryAsync(token);
        }));
        Assert.True(error.IsSafeToRetry);
        Assert.Equal(1, runs);
        Assert.Empty(server.Statements("COMMIT"));
    }

    [Theory]
    [InlineData("57P03: the shard is being replaced")]
    [InlineData("conflict (SQLSTATE 40001)")]
    public async Task A_refusal_on_the_transactions_own_connection_runs_it_again(string refusal)
    {
        var refused = false;
        await using var server = new FakeServer
        {
            Answer = text =>
            {
                if (text.Contains("NOTICES"))
                {
                    return [4, .. Message('S', "rdb.refusals\0exact\0"), .. Message('Z', "I")];
                }

                if (!text.Contains("UPDATE") || refused)
                {
                    return Blocks(text);
                }

                refused = true;
                return Gateway(refusal);
            },
        };
        await using var source = new RasterizedDbDataSource(server.ConnectionString("Notices=true"));
        var runs = 0;
        await source.ExecuteInTransactionAsync(async (connection, _, token) =>
        {
            runs++;
            await new RasterizedDbCommand("UPDATE one", connection) { ResultFormat = RasterizedDbResultFormat.Binary }.ExecuteNonQueryAsync(token);
        }).WaitAsync(Bound);
        Assert.Equal(2, runs);
        Assert.Single(server.Statements("COMMIT"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Not_now_is_trusted_only_from_a_gateway_that_says_its_refusals_are_exact(bool exact)
    {
        await using var server = new FakeServer
        {
            Answer = text => text.Contains("UPDATE")
                ? Gateway("57P03: the shard is being replaced")
                : exact ? [4, .. Message('S', "rdb.refusals\0exact\0"), .. Message('Z', "I")] : [4, .. Message('Z', "I")],
        };
        await using var source = new RasterizedDbDataSource(server.ConnectionString("Notices=true"));
        await using var connection = await source.OpenConnectionAsync();
        var error = await Fails(() => new RasterizedDbCommand("UPDATE one", connection).ExecuteNonQueryAsync());
        Assert.Equal(RasterizedDbErrorKind.Server, error.Kind);
        Assert.Equal("57P03", error.SqlState);
        Assert.Equal("the shard is being replaced", error.Message);
        Assert.Equal(exact, error.IsSafeToRetry);
        Assert.Single(server.Statements("UPDATE one"));
    }

    /// <summary>Catches a script run a second time because its last statement was refused, while the ones before it had run.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Not_now_inside_a_script_is_not_safe(bool earlier)
    {
        byte[] held = [.. Message('E', "SERROR\0C57P03\0Mheld\0\0"), .. Message('Z', "I")];
        await using var server = new FakeServer
        {
            Answer = text => text.Contains("UPDATE")
                ? earlier ? [4, .. Message('C', "INSERT 0 1\0"), .. held] : [4, .. held]
                : [4, .. Message('S', "rdb.refusals\0exact\0"), .. Message('Z', "I")],
        };
        await using var source = new RasterizedDbDataSource(server.ConnectionString("Notices=true"));
        await using var connection = await source.OpenConnectionAsync();
        var command = new RasterizedDbCommand("INSERT INTO t VALUES (1); UPDATE t SET a = 1", connection) { ResultFormat = RasterizedDbResultFormat.Text };
        var error = await Fails(() => command.ExecuteNonQueryAsync());
        Assert.Equal("57P03", error.SqlState);
        Assert.Equal(!earlier, error.IsSafeToRetry);
    }

    [Fact]
    public void The_code_a_gateway_begins_with_is_read()
    {
        Assert.Equal("57P03", RasterizedDbException.FromServer("57P03: not now").SqlState);
        Assert.Null(RasterizedDbException.FromServer("ERROR: not a code").SqlState);
        Assert.Equal("40001", RasterizedDbException.FromServer("57P03: x (SQLSTATE 40001)").SqlState);
        Assert.True(RasterizedDbException.FromServer("57P03: x", exact: true).IsSafeToRetry);
        Assert.False(RasterizedDbException.FromServer("57P01: x", exact: true).IsSafeToRetry);
        Assert.False(RasterizedDbException.FromServer("57P03: x").IsSafeToRetry);
        Assert.True(RasterizedDbException.FromServer("x (SQLSTATE 40P01)").IsSafeToRetry);
    }
}
