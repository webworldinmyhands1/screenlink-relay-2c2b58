FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /src
COPY ScreenLink.Relay.csproj ./
RUN dotnet restore
COPY Program.cs ./
RUN dotnet publish --no-restore -c Release -o /output

FROM mcr.microsoft.com/dotnet/aspnet:8.0
WORKDIR /app
COPY --from=build /output/ ./
USER $APP_UID
EXPOSE 8080
ENTRYPOINT ["dotnet", "ScreenLink.Relay.dll"]
