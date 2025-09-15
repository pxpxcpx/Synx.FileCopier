using Synx.Common.FileSystem.Structures;
using Synx.Common.Verification;
using Synx.Common.Verification.Abstractions;

namespace Synx.FileCopier.Verifier;

public static class FileVerifier
{
    public static async ValueTask<byte[]> HashFile(CPath path, HashAlgorithmType algorithmType,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(path);
        var absolute = path.Absolute;
        ArgumentException.ThrowIfNullOrEmpty(absolute);

        await using var stream = File.OpenRead(absolute);
        var r = await HashAlgorithmFactory.HashDataAsync(algorithmType, stream, cancellationToken);

        return r;
    }
}