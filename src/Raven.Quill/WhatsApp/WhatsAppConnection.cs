using Raven.Quill.Channels;

namespace Raven.Quill.WhatsApp;

/// Checks the values that the user copied from Meta before we save them. Each method returns what is wrong, or null.
internal static class WhatsAppConnection
{
    private const string SendPermission = "whatsapp_business_messaging";
    private const string ManagePermission = "whatsapp_business_management";
    private const int InvalidParameter = 100;

    // Meta's temporary token lasts about an hour, the other ones last 60 days or never expire
    private static readonly TimeSpan MinTokenLifetime = TimeSpan.FromDays(1);

    public static string? ValidateFormat(WhatsAppSettings settings)
    {
        if (settings.AccessToken.Length == 0)
            return "whatsApp.accessToken is required for a WhatsApp channel";

        // an HTTP header cannot carry anything else
        if (settings.AccessToken.All(c => c is >= '!' and <= '~') == false)
            return "whatsApp.accessToken has a space or another character that Meta's tokens do not have; copy it again";

        if (settings.AppSecret.Length == 0)
            return "whatsApp.appSecret is required for a WhatsApp channel";

        if (IsMetaId(settings.PhoneNumberId) == false)
            return "whatsApp.phoneNumberId is required, digits only; it is the ID that Meta shows next to the number, " +
                   "not the number itself";

        if (IsMetaId(settings.MessagingAccountId) == false)
            return "whatsApp.messagingAccountId is required, digits only; older Meta pages call it the WABA ID";

        return null;
    }

    /// Also fills in what Meta knows about the token and the number.
    public static async Task<string?> ValidateWithMetaAsync(
        WhatsAppApiClient client, WhatsAppSettings settings, CancellationToken ct)
    {
        try
        {
            var token = await client.InspectTokenAsync(settings, ct);
            if (token.Scopes.Contains(SendPermission) == false || token.Scopes.Contains(ManagePermission) == false)
                return $"the access token needs the permissions {SendPermission} and {ManagePermission}; " +
                       "create a token that has both";

            if (token.ExpiresAt is { } expiresAt && expiresAt - DateTime.UtcNow < MinTokenLifetime)
                return $"the access token stops working at {expiresAt:yyyy-MM-dd HH:mm} UTC; create a permanent token " +
                       "for a system user in Meta's business settings";

            var number = await FindPhoneNumberAsync(client, settings, ct);
            if (number is null)
                return $"messaging account {settings.MessagingAccountId} has no phone number with the ID " +
                       $"{settings.PhoneNumberId}; copy both IDs from the same page of the Meta app";

            settings.AccessTokenExpiresAt = token.ExpiresAt;
            settings.DisplayPhoneNumber = number.DisplayPhoneNumber;
            settings.VerifiedName = number.VerifiedName;
            return null;
        }
        catch (WhatsAppApiException e)
        {
            return e.Message;
        }
    }

    public static async Task<string?> SubscribeAppAsync(
        WhatsAppApiClient client, WhatsAppSettings settings, CancellationToken ct)
    {
        try
        {
            await client.SubscribeAppAsync(settings, ct);
            return null;
        }
        catch (WhatsAppApiException e)
        {
            return e.Message;
        }
    }

    private static async Task<WhatsAppPhoneNumber?> FindPhoneNumberAsync(
        WhatsAppApiClient client, WhatsAppSettings settings, CancellationToken ct)
    {
        try
        {
            return await client.FindPhoneNumberAsync(settings, ct);
        }
        catch (WhatsAppApiException e) when (e.Code == InvalidParameter)
        {
            // Meta answers the same for an ID of something else and for an account that the token cannot see
            throw new WhatsAppApiException(
                $"Meta found no messaging account {settings.MessagingAccountId} for this token; check the ID, and that " +
                "the system user of the token has access to the account", e.Status, e.Code, e);
        }
    }

    private static bool IsMetaId(string value) => value.Length > 0 && value.All(char.IsAsciiDigit);
}
