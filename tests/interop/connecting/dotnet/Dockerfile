# The .NET programs of docs/connecting.md. The context is tests/interop. See ../README.md.
FROM mcr.microsoft.com/dotnet/sdk:11.0@sha256:d50f6bd1a60bcc7a16eb0ea542e5663a7ddba5308a35f106c53e5c4465873831
WORKDIR /programs
# The same package as in the TLS test.
COPY tls/dotnet/Tls.csproj ./
COPY connecting/dotnet/*.cs ./
RUN set -e; for program in Messages WebSockets Administration; do \
    mkdir "$program"; mv "$program.cs" "$program"; cp Tls.csproj "$program/$program.csproj"; \
    dotnet publish "$program" -c Release -o "/app/$program"; \
  done
USER $APP_UID
ENTRYPOINT ["sh", "-c", "exec timeout 600 dotnet \"/app/$0/$0.dll\""]
