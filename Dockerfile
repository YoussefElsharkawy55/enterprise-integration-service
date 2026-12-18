FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY Relay/Relay.csproj Relay/
RUN dotnet restore Relay/Relay.csproj
COPY Relay/ Relay/
RUN dotnet publish Relay/Relay.csproj -c Release --no-restore -o /publish

FROM mcr.microsoft.com/dotnet/aspnet:10.0
WORKDIR /app
RUN mkdir /data && chown app:app /data
COPY --from=build /publish .
USER app
ENTRYPOINT ["dotnet","Relay.dll"]
