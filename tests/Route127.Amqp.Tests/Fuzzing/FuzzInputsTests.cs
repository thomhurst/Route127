using Route127.Tests.Shared.Fuzzing;

namespace Route127.Amqp.Tests.Fuzzing;

public class FuzzInputsTests
{
    [Test]
    public async Task The_values_and_messages_are_valid()
    {
        foreach (var input in FuzzInputs.Values())
        {
            await Assert.That(Wire.Validate(input.Bytes)).IsNull().Because(input.Name);
        }

        foreach (var input in FuzzInputs.Messages())
        {
            // Gives an exception for a message that is not valid. Every message has properties and a body.
            var layout = SectionScanner.Scan(input.Bytes);
            await Assert.That(layout.Properties.IsEmpty || layout.Body.IsEmpty).IsFalse().Because(input.Name);
        }
    }
}
