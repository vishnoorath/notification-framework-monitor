using System.Text.RegularExpressions;

namespace NotifHarness.Api.Services;

// Verbatim port of KafkaMetadataListner/Service/FormBodyToJsonKeyValueConverter.cs.
// Multipart/form-data → nested Dictionary/List tree. Skips file fields,
// coerces numeric/boolean strings, applies cattleIds / key[] array conventions.
public static class FormBodyJsonConverter
{
    private static readonly Regex TokenRegex = new(@"[^\[\]]+", RegexOptions.Compiled);

    public static Dictionary<string, object> ExtractJsonStructure(string formDataBody)
    {
        var result = new Dictionary<string, object>();
        if (string.IsNullOrWhiteSpace(formDataBody)) return result;

        // 1. Clean up JSON-escaped string payloads
        var cleaned = formDataBody.Replace("\\r\\n", "\r\n").Replace("\\\"", "\"");

        // Fields that must always be JSON arrays from the first occurrence.
        var strictArrayFields = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "cattleIds" };

        // 2. Boundary-agnostic extraction of form fields.
        const string pattern =
            @"content-disposition: form-data; name=""([^\x00-\x1F""]+)""(?:; filename=""([^""]+)"")?.*?(\r?\n\r?\n)(.*?)\r?\n(?=^--|\r?\n--|$)";
        var matches = Regex.Matches(cleaned, pattern,
            RegexOptions.IgnoreCase | RegexOptions.Singleline | RegexOptions.Multiline);

        foreach (Match match in matches)
        {
            // Skip file fields
            if (!string.IsNullOrEmpty(match.Groups[2].Value)) continue;

            var name = match.Groups[1].Value.Trim();
            var rawValue = match.Groups[4].Value.Trim();

            object? finalValue = rawValue.Equals("null", StringComparison.OrdinalIgnoreCase) ? null : rawValue;
            object processedValue = finalValue ?? string.Empty;

            // Light type coercion: numeric or boolean
            var stringToCheck = processedValue.ToString()!;
            if (!string.IsNullOrWhiteSpace(stringToCheck))
            {
                if (!stringToCheck.Contains('-') && decimal.TryParse(stringToCheck, out var decValue))
                    processedValue = decValue;
                else if (bool.TryParse(stringToCheck, out var boolValue))
                    processedValue = boolValue;
            }

            // Detect `name[]` empty-bracket array notation
            var isEmptyBracketArray = name.EndsWith("[]");
            if (isEmptyBracketArray) name = name[..^2];

            // Tokenise the key path by brackets
            var tokenMatches = TokenRegex.Matches(name);
            var parts = new string[tokenMatches.Count];
            for (var m = 0; m < tokenMatches.Count; m++)
                parts[m] = tokenMatches[m].Value;

            // Fast-path: simple root-level entry
            if (parts.Length == 1 && !isEmptyBracketArray)
            {
                var keyName = parts[0];
                if (strictArrayFields.Contains(keyName))
                {
                    if (!result.ContainsKey(keyName))
                        result[keyName] = new List<object> { processedValue };
                    else if (result[keyName] is List<object> existingList)
                        existingList.Add(processedValue);
                }
                else if (result.ContainsKey(keyName))
                {
                    if (result[keyName] is List<object> existingList)
                        existingList.Add(processedValue);
                    else
                        result[keyName] = new List<object> { result[keyName], processedValue };
                }
                else
                {
                    result[keyName] = processedValue;
                }
                continue;
            }

            // Deep tree walk for nested objects and matrix lists.
            object currentContainer = result;
            for (var i = 0; i < parts.Length; i++)
            {
                var part = parts[i];
                var isLast = i == parts.Length - 1;

                if (isLast)
                {
                    if (currentContainer is List<object> targetList)
                    {
                        var idx = int.TryParse(part, out var parseIdx) ? parseIdx : targetList.Count;
                        while (targetList.Count <= idx) targetList.Add(string.Empty);
                        targetList[idx] = processedValue;
                    }
                    else if (currentContainer is Dictionary<string, object> targetDict)
                    {
                        if (isEmptyBracketArray)
                        {
                            if (!targetDict.ContainsKey(part))
                                targetDict[part] = new List<object> { processedValue };
                            else if (targetDict[part] is List<object> arrayList)
                                arrayList.Add(processedValue);
                        }
                        else
                        {
                            targetDict[part] = processedValue;
                        }
                    }
                }
                else
                {
                    var nextPart = parts[i + 1];
                    var nextIsNumeric = int.TryParse(nextPart, out _);

                    if (currentContainer is Dictionary<string, object> currentDict)
                    {
                        if (!currentDict.ContainsKey(part))
                        {
                            currentDict[part] = nextIsNumeric
                                ? (object)new List<object>()
                                : new Dictionary<string, object>();
                        }
                        currentContainer = currentDict[part];
                    }
                    else if (currentContainer is List<object> currentList)
                    {
                        var idx = int.TryParse(part, out var parseIdx) ? parseIdx : 0;
                        while (currentList.Count <= idx)
                        {
                            currentList.Add(nextIsNumeric
                                ? (object)new List<object>()
                                : new Dictionary<string, object>());
                        }
                        currentContainer = currentList[idx];
                    }
                }
            }
        }

        return result;
    }
}
