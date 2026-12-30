namespace Raven.Quill.Contracts;

/// <param name="TokenValid">Null when Meta gave no answer, so we do not know.</param>
/// <param name="Live">Meta delivered a message to this channel since its last start or settings change, or in the last 7 days.</param>
/// <param name="LastInboundAt">Null until the first message after Quill starts or the settings change.</param>
public sealed record WhatsAppChannelHealthResponse(
    string ChannelId,
    bool Enabled,
    bool? TokenValid,
    string? TokenError,
    bool Live,
    DateTime? LastInboundAt,
    DateTime? LastSignatureFailureAt,
    DateTime? LastSendErrorAt,
    string? LastSendError,
    DateTime? AccessTokenExpiresAt);
