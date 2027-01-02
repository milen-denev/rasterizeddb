using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;
using RasterizedDb.Data.Internal;

namespace RasterizedDb.Data;

/// <summary>How <see cref="RasterizedDbAdmin.ExportCrdbAsync"/> writes a <c>.crdb</c> file.</summary>
public sealed class RasterizedDbCrdbExport
{
    /// <summary>
    /// Delete the rows from the table once the file is safely on disk. The file may then be the only copy
    /// of them, so a drain does not replace a file already at the path: it fails and deletes nothing.
    /// </summary>
    public bool Drain { get; set; }

    /// <summary>Let a <see cref="Drain"/> replace a file already at the path. Any other export always does.</summary>
    public bool Replace { get; set; }

    /// <summary>Bytes of the caller's own kept in the file's header (at most 1 MiB).</summary>
    public ReadOnlyMemory<byte> Meta { get; set; }

    /// <summary>The file's id; the server makes one when this is not set.</summary>
    public Guid? FileId { get; set; }
}

/// <summary>How <see cref="RasterizedDbAdmin.ImportCrdbAsync"/> takes a <c>.crdb</c> file.</summary>
public sealed class RasterizedDbCrdbImport
{
    private readonly List<(string Column, string Value)> _set = [];

    /// <summary>Take a file's id one time only: a file imported into the table before stores nothing.</summary>
    public bool Once { get; set; }

    /// <summary>A broker topic that gets one message when the import commits.</summary>
    public string? PublishTo { get; set; }

    internal IReadOnlyList<(string Column, string Value)> Values => _set;

    /// <summary>Gives <paramref name="column"/> one value in every row the file brings.</summary>
    public RasterizedDbCrdbImport Set(string column, object? value)
    {
        using var writer = new ByteWriter(64);
        LiteralWriter.WriteObject(writer, value);
        _set.Add((RasterizedDbAdmin.Ident(column), Encoding.UTF8.GetString(writer.WrittenMemory.Span)));
        return this;
    }

    /// <summary>Gives <paramref name="column"/> the time of the import in every row.</summary>
    public RasterizedDbCrdbImport SetNow(string column)
    {
        _set.Add((RasterizedDbAdmin.Ident(column), "now()"));
        return this;
    }
}

/// <summary>What an export wrote.</summary>
/// <param name="Rows">The rows in the file.</param>
/// <param name="Bytes">The file's length.</param>
/// <param name="FileId">The file's id.</param>
/// <param name="Sha256">The SHA-256 the file ends with, over all that precedes it.</param>
public sealed record RasterizedDbCrdbExported(long Rows, long Bytes, Guid FileId, byte[] Sha256);

/// <summary>What an import took.</summary>
/// <param name="Rows">The rows stored.</param>
/// <param name="Repeat">The file was imported before and <see cref="RasterizedDbCrdbImport.Once"/> was asked: nothing was taken.</param>
public sealed record RasterizedDbCrdbImported(long Rows, bool Repeat);

/// <summary>A <c>.crdb</c> file's header.</summary>
/// <param name="FileId">The file's id.</param>
/// <param name="MadeAt">When it was written.</param>
/// <param name="Rows">The rows it holds.</param>
/// <param name="Groups">The row groups they are in.</param>
/// <param name="Meta">The caller's block.</param>
/// <param name="Table">The table it was written from.</param>
/// <param name="Columns">Its columns: each one's name and its type as SQL writes it.</param>
public sealed record RasterizedDbCrdbInfo(
    Guid FileId,
    DateTimeOffset MadeAt,
    long Rows,
    int Groups,
    byte[] Meta,
    string Table,
    IReadOnlyList<(string Name, string SqlType)> Columns);

/// <summary>
/// <c>.crdb</c> files on disk: rows held column by column, encoded and compressed as the server's
/// columnar tables hold them, with a header and a SHA-256 over all of it.
/// </summary>
public static class RasterizedDbCrdbFile
{
    private static ReadOnlySpan<byte> Magic => "CRDB\x01\r\n\0"u8;

    /// <summary>Reads the header of the file at <paramref name="path"/>.</summary>
    /// <exception cref="InvalidDataException">The file is not a <c>.crdb</c> file, or its header is damaged.</exception>
    public static RasterizedDbCrdbInfo Info(string path)
    {
        using var file = File.OpenRead(path);
        Span<byte> head = stackalloc byte[12];
        if (file.ReadAtLeast(head, 12, throwOnEndOfStream: false) < 12 || !head[..8].SequenceEqual(Magic))
        {
            throw new InvalidDataException($"{path}: is not a .crdb file");
        }

        var length = BinaryPrimitives.ReadUInt32LittleEndian(head[8..]);
        if (length > 16 << 20)
        {
            throw new InvalidDataException($"{path}: is not a .crdb file: a header of {length} bytes");
        }

        var header = new byte[length + 4];
        if (file.ReadAtLeast(header, header.Length, throwOnEndOfStream: false) < header.Length)
        {
            throw new InvalidDataException($"{path}: ends early");
        }

        var body = header.AsSpan(0, (int)length);
        if (Crc32(body) != BinaryPrimitives.ReadUInt32LittleEndian(header.AsSpan((int)length)))
        {
            throw new InvalidDataException($"{path}: is damaged: its header's checksum does not match");
        }

        try
        {
            return Parse(body);
        }
        catch (Exception e) when (e is ArgumentOutOfRangeException or DecoderFallbackException)
        {
            throw new InvalidDataException($"{path}: is damaged: its header cannot be read");
        }
    }

    private static uint Crc32(ReadOnlySpan<byte> bytes)
    {
        var crc = ~0u;
        foreach (var b in bytes)
        {
            crc ^= b;
            for (var i = 0; i < 8; i++)
            {
                crc = (crc >> 1) ^ (0xEDB88320u & (0u - (crc & 1)));
            }
        }

        return ~crc;
    }

    private static RasterizedDbCrdbInfo Parse(ReadOnlySpan<byte> h)
    {
        var at = 0;
        ReadOnlySpan<byte> Take(ref ReadOnlySpan<byte> from, int n)
        {
            var part = from.Slice(at, n);
            at += n;
            return part;
        }

        var version = BinaryPrimitives.ReadUInt16LittleEndian(Take(ref h, 2));
        Take(ref h, 2);
        if (version != 1)
        {
            throw new ArgumentOutOfRangeException(nameof(h));
        }

        // The id is the sixteen bytes as written, read as a UUID is written.
        var id = new Guid(Take(ref h, 16), bigEndian: true);
        var madeAt = (long)BinaryPrimitives.ReadUInt64LittleEndian(Take(ref h, 8));
        var rows = (long)BinaryPrimitives.ReadUInt64LittleEndian(Take(ref h, 8));
        var groups = (int)BinaryPrimitives.ReadUInt32LittleEndian(Take(ref h, 4));
        var meta = Take(ref h, checked((int)BinaryPrimitives.ReadUInt32LittleEndian(Take(ref h, 4)))).ToArray();
        var strict = new UTF8Encoding(false, throwOnInvalidBytes: true);
        var table = strict.GetString(Take(ref h, BinaryPrimitives.ReadUInt16LittleEndian(Take(ref h, 2))));
        var count = BinaryPrimitives.ReadUInt16LittleEndian(Take(ref h, 2));
        var columns = new List<(string, string)>(count);
        for (var i = 0; i < count; i++)
        {
            var name = strict.GetString(Take(ref h, BinaryPrimitives.ReadUInt16LittleEndian(Take(ref h, 2))));
            var type = strict.GetString(Take(ref h, BinaryPrimitives.ReadUInt16LittleEndian(Take(ref h, 2))));
            Take(ref h, 3);
            columns.Add((name, type));
        }

        return new RasterizedDbCrdbInfo(id, DateTimeOffset.UnixEpoch.AddTicks(madeAt * 10), rows, groups, meta, table, columns);
    }

    /// <summary>Checks the file at <paramref name="path"/> against the SHA-256 it ends with, and returns it.</summary>
    /// <exception cref="InvalidDataException">The file is too short, or its content does not match its hash.</exception>
    public static byte[] Verify(string path)
    {
        using var file = File.OpenRead(path);
        if (file.Length < 8 + 4 + 4 + 1 + 32)
        {
            throw new InvalidDataException($"{path}: is not a .crdb file: it is too short");
        }

        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        var left = file.Length - 32;
        var buffer = new byte[1 << 20];
        while (left > 0)
        {
            var n = file.Read(buffer, 0, (int)Math.Min(left, buffer.Length));
            if (n == 0)
            {
                throw new InvalidDataException($"{path}: ends early");
            }

            hash.AppendData(buffer, 0, n);
            left -= n;
        }

        var said = new byte[32];
        file.ReadExactly(said);
        if (!hash.GetHashAndReset().AsSpan().SequenceEqual(said))
        {
            throw new InvalidDataException($"{path}: is damaged: its SHA-256 does not match its content");
        }

        return said;
    }
}

/// <content><c>.crdb</c> files: a table's rows written to a file, and a file taken into a table.</content>
public readonly partial struct RasterizedDbAdmin
{
    // The bytes of a file one statement carries to the server, and the pieces read from it at a time.
    private const int CrdbPiece = 256 << 10;
    private const int CrdbPiecesAtOnce = 4;

    private static string CrdbPieces() => "rdb_crdb_pieces_" + Convert.ToHexString(RandomNumberGenerator.GetBytes(8)).ToLowerInvariant();

    // The statement's row count is in its command tag (EXPORT n, IMPORT n), which the text answer carries.
    private async Task<long> CrdbRun(string sql, CancellationToken cancellation)
    {
        using var command = new RasterizedDbCommand(sql, _connection) { ResultFormat = RasterizedDbResultFormat.Text };
        await using var reader = await Read(command, cancellation).ConfigureAwait(false);
        return Math.Max(0, reader.RowsAffected);
    }

    private async Task<RasterizedDbTransaction> CrdbBegin(CancellationToken cancellation) =>
        _sync ? _connection.BeginTransaction() : (RasterizedDbTransaction)await _connection.BeginTransactionAsync(cancellation).ConfigureAwait(false);

    private async Task CrdbEnd(RasterizedDbTransaction transaction, bool commit, CancellationToken cancellation)
    {
        if (_sync)
        {
            if (commit)
            {
                transaction.Commit();
            }
            else
            {
                transaction.Rollback();
            }
        }
        else if (commit)
        {
            await transaction.CommitAsync(cancellation).ConfigureAwait(false);
        }
        else
        {
            await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
        }
    }

    private static IOException CrdbFileThere(string path) => new(
        $"{path}: there is a file already, and a drain does not replace one: it may be the only copy of its rows (nothing was deleted; allow it with Replace)");

    /// <summary>
    /// Writes every row of <paramref name="table"/> to a <c>.crdb</c> file at <paramref name="path"/>,
    /// replacing a file already there unless it drains the table
    /// (<see cref="RasterizedDbCrdbExport.Replace"/> allows that too).
    /// </summary>
    /// <remarks>
    /// Runs in one transaction on this connection, which must not be in one. The file is written beside
    /// <paramref name="path"/> under another name, checked against the hash it ends with, flushed to
    /// disk and renamed into place; only then does the transaction commit, which is when
    /// <see cref="RasterizedDbCrdbExport.Drain"/>'s delete takes effect. A failure before that leaves
    /// the table as it was and no file. Needs a server that knows <c>.crdb</c> files and the right to
    /// create a table: the file comes through one, made for the call and dropped by it.
    /// </remarks>
    public async Task<RasterizedDbCrdbExported> ExportCrdbAsync(
        string table,
        string path,
        RasterizedDbCrdbExport? options = null,
        CancellationToken cancellationToken = default)
    {
        options ??= new RasterizedDbCrdbExport();
        var onlyCopy = options.Drain && !options.Replace;
        if (onlyCopy && Path.Exists(path))
        {
            throw CrdbFileThere(path);
        }

        var pieces = CrdbPieces();
        var sql = new StringBuilder("EXPORT CRDB FROM ").Append(Ident(table)).Append(" INTO ").Append(pieces);
        if (options.Drain)
        {
            sql.Append(" DRAIN");
        }

        if (!options.Meta.IsEmpty)
        {
            sql.Append(" META '").Append(Convert.ToHexString(options.Meta.Span).ToLowerInvariant()).Append('\'');
        }

        if (options.FileId is { } id)
        {
            sql.Append(" FILE ID '").Append(Convert.ToHexString(id.ToByteArray(bigEndian: true)).ToLowerInvariant()).Append('\'');
        }

        var part = path + ".part";
        var transaction = await CrdbBegin(cancellationToken).ConfigureAwait(false);
        try
        {
            var rows = await CrdbRun(sql.ToString(), cancellationToken).ConfigureAwait(false);
            long bytes = 0;
            byte[] said;
            using (var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256))
            await using (var file = new FileStream(part, FileMode.Create, FileAccess.Write, FileShare.None))
            {
                // The last 32 bytes are the hash itself: held back from it.
                var tail = new MemoryStream();
                for (long at = 0; ; at += CrdbPiecesAtOnce)
                {
                    var got = await Query(
                        $"SELECT piece FROM {pieces} WHERE seq >= {at} AND seq < {at + CrdbPiecesAtOnce} ORDER BY seq",
                        static r => r.GetFieldValue<byte[]>(0),
                        cancellationToken).ConfigureAwait(false);
                    foreach (var piece in got)
                    {
                        file.Write(piece);
                        bytes += piece.Length;
                        tail.Write(piece);
                        if (tail.Length > 32)
                        {
                            var all = tail.GetBuffer().AsSpan(0, (int)tail.Length);
                            hash.AppendData(all[..^32]);
                            var keep = all[^32..].ToArray();
                            tail.SetLength(0);
                            tail.Write(keep);
                        }
                    }

                    if (got.Count < CrdbPiecesAtOnce)
                    {
                        break;
                    }
                }

                said = tail.ToArray();
                if (said.Length != 32 || !hash.GetHashAndReset().AsSpan().SequenceEqual(said))
                {
                    throw new InvalidDataException($"{part}: is not the file the server wrote: its SHA-256 does not match its content");
                }

                file.Flush(flushToDisk: true);
            }

            var fileId = RasterizedDbCrdbFile.Info(part).FileId;
            try
            {
                File.Move(part, path, overwrite: !onlyCopy);
            }
            catch (IOException) when (onlyCopy && Path.Exists(path))
            {
                throw CrdbFileThere(path);
            }

            await Run($"DROP TABLE {pieces}", cancellationToken).ConfigureAwait(false);
            await CrdbEnd(transaction, commit: true, cancellationToken).ConfigureAwait(false);
            return new RasterizedDbCrdbExported(rows, bytes, fileId, said);
        }
        catch
        {
            try
            {
                await CrdbEnd(transaction, commit: false, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // The first failure is the one to report.
            }

            File.Delete(part);
            throw;
        }
        finally
        {
            transaction.Dispose();
        }
    }

    /// <summary>
    /// Takes the <c>.crdb</c> file at <paramref name="path"/> into <paramref name="table"/>: all of it
    /// or none of it.
    /// </summary>
    /// <remarks>
    /// Runs in one transaction on this connection, which must not be in one. The file's columns are
    /// matched to the table's by name: a column the table does not have refuses the file; one the file
    /// does not have takes the column's default, or NULL. The server checks the file, chunk by chunk
    /// and against the hash it ends with, before the import commits.
    /// </remarks>
    public async Task<RasterizedDbCrdbImported> ImportCrdbAsync(
        string table,
        string path,
        RasterizedDbCrdbImport? options = null,
        CancellationToken cancellationToken = default)
    {
        options ??= new RasterizedDbCrdbImport();
        var pieces = CrdbPieces();
        var sql = new StringBuilder("IMPORT CRDB INTO ").Append(Ident(table)).Append(" FROM ").Append(pieces);
        if (options.Once)
        {
            sql.Append(" ONCE");
        }

        if (options.Values.Count > 0)
        {
            sql.Append(" SET (").AppendJoin(", ", options.Values.Select(static v => $"{v.Column} = {v.Value}")).Append(')');
        }

        if (options.PublishTo is { } topic)
        {
            sql.Append(" PUBLISH TO ").Append(Ident(topic));
        }

        var held = RasterizedDbCrdbFile.Info(path).Rows;
        await using var file = File.OpenRead(path);
        var transaction = await CrdbBegin(cancellationToken).ConfigureAwait(false);
        try
        {
            await Run($"CREATE TABLE {pieces} (seq INTEGER PRIMARY KEY, piece BYTEA NOT NULL)", cancellationToken).ConfigureAwait(false);
            var buffer = new byte[CrdbPiece];
            using var writer = new ByteWriter(CrdbPiece * 2 + 128);
            for (long seq = 0; ; seq++)
            {
                var n = file.ReadAtLeast(buffer, buffer.Length, throwOnEndOfStream: false);
                if (n == 0)
                {
                    break;
                }

                writer.Clear();
                writer.WriteAscii($"INSERT INTO {pieces} (seq, piece) VALUES ({seq}, ");
                LiteralWriter.WriteBytes(writer, buffer.AsSpan(0, n));
                writer.WriteByte((byte)')');
                await Run(Encoding.ASCII.GetString(writer.WrittenMemory.Span), cancellationToken).ConfigureAwait(false);
                if (n < buffer.Length)
                {
                    break;
                }
            }

            var rows = await CrdbRun(sql.ToString(), cancellationToken).ConfigureAwait(false);
            await Run($"DROP TABLE {pieces}", cancellationToken).ConfigureAwait(false);
            await CrdbEnd(transaction, commit: true, cancellationToken).ConfigureAwait(false);
            return new RasterizedDbCrdbImported(rows, options.Once && rows == 0 && held > 0);
        }
        catch
        {
            try
            {
                await CrdbEnd(transaction, commit: false, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // The first failure is the one to report.
            }

            throw;
        }
        finally
        {
            transaction.Dispose();
        }
    }

    /// <summary><see cref="ExportCrdbAsync"/>, sent with blocking I/O on the calling thread.</summary>
    public RasterizedDbCrdbExported ExportCrdb(string table, string path, RasterizedDbCrdbExport? options = null) =>
        Blocking.ExportCrdbAsync(table, path, options).GetAwaiter().GetResult();

    /// <summary><see cref="ImportCrdbAsync"/>, sent with blocking I/O on the calling thread.</summary>
    public RasterizedDbCrdbImported ImportCrdb(string table, string path, RasterizedDbCrdbImport? options = null) =>
        Blocking.ImportCrdbAsync(table, path, options).GetAwaiter().GetResult();
}
