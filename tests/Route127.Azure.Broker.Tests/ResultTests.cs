namespace Route127.Azure.Broker.Tests;

public class ResultTests
{
    [Test]
    public async Task Default_error_is_success()
    {
        await Assert.That(default(BrokerError).IsSuccess).IsTrue();
    }

    [Test]
    public async Task Every_code_except_None_is_a_failure()
    {
        var failures = Enum.GetValues<BrokerErrorCode>().Where(code => !new BrokerError(code).IsSuccess);

        await Assert.That(failures).IsEquivalentTo(Enum.GetValues<BrokerErrorCode>().Except([BrokerErrorCode.None]));
    }

    [Test]
    public async Task Successful_result_has_its_value()
    {
        var result = new BrokerResult<string>(default, "value");

        await Assert.That(result.IsSuccess).IsTrue();
        await Assert.That(result.Value).IsEqualTo("value");
    }

    [Test]
    public async Task Failed_result_has_its_error_and_no_value()
    {
        var result = new BrokerResult<string>(new BrokerError(BrokerErrorCode.EntityNotFound, "detail"), null);

        await Assert.That(result.IsSuccess).IsFalse();
        await Assert.That(result.Error.Code).IsEqualTo(BrokerErrorCode.EntityNotFound);
        await Assert.That(result.Error.Detail).IsEqualTo("detail");
        await Assert.That(result.Value).IsNull();
    }

    [Test]
    public async Task Result_without_error_and_value_is_an_internal_error()
    {
        BrokerResult<string>[] results = [default, new(default, null)];

        foreach (var result in results)
        {
            await Assert.That(result.IsSuccess).IsFalse();
            await Assert.That(result.Error.Code).IsEqualTo(BrokerErrorCode.InternalError);
        }
    }

    [Test]
    public async Task Default_of_a_value_type_is_a_successful_value()
    {
        var result = default(BrokerResult<int>);

        await Assert.That(result.IsSuccess).IsTrue();
        await Assert.That(result.Error.Code).IsEqualTo(BrokerErrorCode.None);
    }

    [Test]
    public async Task Successful_session_state_tells_null_from_empty()
    {
        var none = new SessionStateResult(default, null);
        var empty = new SessionStateResult(default, ReadOnlyMemory<byte>.Empty);

        await Assert.That(none.Error.IsSuccess).IsTrue();
        await Assert.That(none.State.HasValue).IsFalse();
        await Assert.That(empty.State.HasValue).IsTrue();
    }
}
