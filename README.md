# SignalrThreadedApp

A high-performance, real-time ASP.NET Core application that demonstrates how to process queued database lookups using a custom thread pool and deliver results to browser clients via SignalR.

## Features

- **REST API** for submitting lookup requests.
- **Custom Work Queue** with configurable worker threads for efficient, parallel processing.
- **SQL Server Integration** for data retrieval.
- **Real-time Updates** to all connected browser clients using SignalR.
- **Cancellation Support** for client requests.
- **Scalable and Thread-safe** design.

## Architecture Overview

1. **Client** sends a GET request to `/api/lookup?rfId=...`.
2. **LookupController** enqueues the request as a `WorkItem` in the `WorkQueue`.
3. **WorkQueue** processes items using a pool of worker threads, each executing the provided async work function (database query).
4. **Result** is returned to the API caller and broadcast to all connected SignalR clients.
5. **Browser UI** (see `wwwroot/index.html`) displays real-time responses as they arrive.

## Project Structure

- `Controllers/LookupController.cs` — API endpoint for lookups.
- `WorkQueue.cs` — Thread pool and queue logic.
- `ResponseHub.cs` — SignalR hub for real-time communication.
- `Program.cs` — Application startup and DI configuration.
- `appsettings.json` — Configuration (logging, connection strings).
- `wwwroot/index.html` — Example client UI.

## Getting Started

### Prerequisites

- [.NET 8 SDK](https://dotnet.microsoft.com/download)
- SQL Server instance (local or remote)

### Configuration

Edit `appsettings.json` to set your SQL Server connection string:
