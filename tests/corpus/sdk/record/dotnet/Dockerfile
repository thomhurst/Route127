FROM mcr.microsoft.com/dotnet/sdk:10.0
WORKDIR /client
COPY client.cs .
RUN dotnet build client.cs -o out
CMD ["dotnet", "out/client.dll"]
