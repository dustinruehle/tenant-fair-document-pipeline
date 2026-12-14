namespace Pipeline.Core;

/// <summary>
/// The event on Event Hubs. The partition key is the document id, not the tenant.
/// The large document body stays in Blob storage; the event carries only its name.
/// Target is the Temporal target (local or cloud) the upload was made for; the consumer skips the other target's events.
/// </summary>
public sealed record DocumentEvent(
    string RunId,
    string TenantId,
    string DocumentId,
    string BlobName,
    int SizeBytes,
    DateTime PublishedAt,
    string? Target = null);

/// <summary>The small subset of the large document that extraction needs (about 1 to 2 KB).</summary>
public sealed record ExtractionInput(
    string DocumentId,
    string Title,
    IReadOnlyList<string> Parties,
    int Pages,
    string Excerpt);

public sealed record ExtractedFields(string Model, IReadOnlyDictionary<string, string> Fields);

public sealed record DocumentResult(string DocumentId, string RecordId, int ExtractionPasses, int FieldCount);
