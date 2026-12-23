# The .NET SDK over a secure WebSocket. The context is tests/interop. See ../README.md.
FROM mcr.microsoft.com/dotnet/sdk:11.0@sha256:d50f6bd1a60bcc7a16eb0ea542e5663a7ddba5308a35f106c53e5c4465873831
WORKDIR /tls
COPY tls/dotnet/Tls.csproj tls/dotnet/Program.cs ./
RUN dotnet publish -c Release -o /app
# .NET on Linux adds this file to the certificates that it trusts.
ENV SSL_CERT_FILE=/tls/certificate.pem
USER $APP_UID
CMD ["timeout", "120", "dotnet", "/app/Tls.dll"]
