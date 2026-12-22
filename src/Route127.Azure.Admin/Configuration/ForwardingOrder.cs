namespace Route127.Azure.Admin;

/// <summary>Puts forwarding targets before their sources.</summary>
internal static class ForwardingOrder
{
    /// <summary>
    /// Sorts items with Tarjan's algorithm for strongly connected components, which finds the targets of an item first. It uses
    /// no recursion, because a file can have a chain of any length.
    /// </summary>
    /// <param name="targets">For each item, the items that it forwards to.</param>
    /// <returns>
    /// The items in order, and each group of items that forward to each other in a circle. No order is right for those.
    /// </returns>
    public static (List<int> Order, List<List<int>> Circles) Sort(IReadOnlyList<IReadOnlyList<int>> targets)
    {
        List<int> order = new(targets.Count);
        List<List<int>> circles = [];
        var numbers = new int[targets.Count]; // The order of discovery from 1, or 0 before that.
        var lowest = new int[targets.Count]; // The lowest number of an open item that can be reached.
        var isOpen = new bool[targets.Count];
        Stack<int> open = new();
        Stack<(int Item, int Next)> path = new();
        var count = 0;

        for (var root = 0; root < targets.Count; root++)
        {
            if (numbers[root] == 0)
            {
                Enter(root);
            }

            while (path.TryPop(out var step))
            {
                var (item, next) = step;
                if (next < targets[item].Count)
                {
                    path.Push((item, next + 1));
                    var target = targets[item][next];
                    if (numbers[target] == 0)
                    {
                        Enter(target);
                    }
                    else if (isOpen[target])
                    {
                        lowest[item] = Math.Min(lowest[item], numbers[target]);
                    }

                    continue;
                }

                if (lowest[item] == numbers[item])
                {
                    Close(item);
                }

                if (path.TryPeek(out var source))
                {
                    lowest[source.Item] = Math.Min(lowest[source.Item], lowest[item]);
                }
            }
        }

        return (order, circles);

        void Enter(int item)
        {
            numbers[item] = lowest[item] = ++count;
            isOpen[item] = true;
            open.Push(item);
            path.Push((item, 0));
        }

        void Close(int first)
        {
            List<int> group = [];
            int item;
            do
            {
                item = open.Pop();
                isOpen[item] = false;
                group.Add(item);
            }
            while (item != first);

            group.Sort();
            order.AddRange(group);
            if (group.Count > 1 || targets[first].Contains(first))
            {
                circles.Add(group);
            }
        }
    }
}
