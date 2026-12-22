namespace Route127.Azure.Admin;

/// <summary>The three forms of an entry. They differ in the elements that they leave out.</summary>
[Flags]
public enum EntryForm : byte
{
    /// <summary>The response to a get, and an entry of a feed. Has every element.</summary>
    Get = 1,

    /// <summary>The response to a create.</summary>
    Create = 2,

    /// <summary>The response to an update.</summary>
    Update = 4,
}
