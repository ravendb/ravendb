using Raven.Client.Documents.Operations.AI.Agents;

namespace Raven.Quill.Channels;

internal static class WhatsAppParameterBindings
{
    internal readonly record struct BindResult(
        Dictionary<string, string>? Parameters, string? Error, bool PhoneNumberHidden = false);

    /// <param name="senderPhoneNumber">Null when the customer hides their number, which WhatsApp allows.</param>
    internal static BindResult Bind(
        AiAgentConfiguration config,
        Dictionary<string, ChannelParameterBinding> channelBindings,
        string senderUserId,
        string? senderPhoneNumber)
    {
        var bound = new Dictionary<string, string>();

        foreach (var (name, binding) in channelBindings)
        {
            if (binding is null)
                continue;

            switch (binding.Source)
            {
                case ChannelParameterSource.Constant:
                    bound[name] = binding.Value ?? "";
                    break;

                case ChannelParameterSource.UserId:
                    bound[name] = senderUserId;
                    break;

                case ChannelParameterSource.PhoneNumber:
                    // an empty value could match rows that have no phone number, which belong to someone else
                    if (string.IsNullOrEmpty(senderPhoneNumber))
                        return new BindResult(null,
                            $"parameter '{name}': WhatsApp user {senderUserId} hides their phone number",
                            PhoneNumberHidden: true);

                    bound[name] = ToInternationalFormat(senderPhoneNumber);
                    break;

                default:
                    return new BindResult(null, $"parameter '{name}' has an unsupported binding source {binding.Source}");
            }
        }

        var unbound = new List<string>();
        foreach (var parameter in config.Parameters ?? [])
        {
            if (string.IsNullOrWhiteSpace(parameter.Name) == false && bound.ContainsKey(parameter.Name) == false)
                unbound.Add(parameter.Name);
        }

        if (unbound.Count > 0)
            return new BindResult(null, $"agent '{config.Identifier}' has unbound parameter(s): {string.Join(", ", unbound)}");

        return new BindResult(bound, null);
    }

    // Meta sends the number as digits only, with the country code and without the plus sign
    private static string ToInternationalFormat(string phoneNumber) =>
        phoneNumber.StartsWith('+') ? phoneNumber : $"+{phoneNumber}";
}
