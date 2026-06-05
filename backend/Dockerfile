# --------- build stage ---------
FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /src

# Restore against the csproj only first, so subsequent code changes don't bust the layer cache.
COPY NotifHarness.sln ./
COPY src/NotifHarness.Api/NotifHarness.Api.csproj src/NotifHarness.Api/
RUN dotnet restore src/NotifHarness.Api/NotifHarness.Api.csproj

# Now copy the rest and publish.
COPY src/ src/
RUN dotnet publish src/NotifHarness.Api/NotifHarness.Api.csproj \
        -c Release \
        -o /publish \
        --no-restore \
        /p:UseAppHost=false

# --------- runtime stage ---------
FROM mcr.microsoft.com/dotnet/aspnet:8.0 AS runtime
WORKDIR /app
COPY --from=build /publish ./

ENV ASPNETCORE_URLS=http://+:5080 \
    DOTNET_RUNNING_IN_CONTAINER=true \
    DOTNET_SYSTEM_GLOBALIZATION_INVARIANT=false

EXPOSE 5080
ENTRYPOINT ["dotnet", "NotifHarness.Api.dll"]
