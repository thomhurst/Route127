# The sample server for the tests of the benchmark tools. The build context is a directory with its build output.
FROM mcr.microsoft.com/dotnet/runtime:11.0
LABEL route127.gc-mode="workstation, concurrent"
COPY Route127.Bench.SampleServer.dll Route127.Bench.SampleServer.runtimeconfig.json Microsoft.Azure.Amqp.dll /app/
EXPOSE 5300 5672
USER $APP_UID
ENTRYPOINT ["/usr/bin/dotnet", "/app/Route127.Bench.SampleServer.dll"]
