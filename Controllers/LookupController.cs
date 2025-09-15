using System.Diagnostics;
using System.Net;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Data.SqlClient;

namespace SignalrThreadedApp.Controllers
{
    [Route("api/[controller]")]
    [ApiController]
    public class LookupController : ControllerBase
    {
        private readonly WorkQueue _queue;
        private readonly ILogger<LookupController> _logger;
        private readonly IConfiguration _config;
        private readonly IHubContext<ResponseHub> _hub;

        public LookupController(WorkQueue queue,
            ILogger<LookupController> logger,
            IConfiguration config,
            IHubContext<ResponseHub> hub)
        {
            _queue = queue;
            _logger = logger;
            _config = config;
            _hub = hub;
        }

        [HttpGet]
        public async Task<IActionResult> GeValue([FromQuery] string rfId, CancellationToken cancellationToken)
        {
            try
            {
                if (_queue.QueueCount > 50_000)
                    return StatusCode((int)HttpStatusCode.ServiceUnavailable, "Server busy - try again");

                var timer = Stopwatch.StartNew();
                var tcs = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

                var item = new WorkItem
                {
                    Input = rfId,
                    Completion = tcs,
                    CancellationToken = cancellationToken,
                    WorkFunc = async () =>
                    {
                        var connString = _config.GetConnectionString("DefaultConnection");
                        using var conn = new SqlConnection(connString);
                        using var cmd = new SqlCommand("SELECT utn FROM Test WHERE rfId = @rfId", conn);
                        cmd.Parameters.AddWithValue("@rfId", rfId);

                        await conn.OpenAsync(cancellationToken);
                        var result = await cmd.ExecuteScalarAsync(cancellationToken);
                        if (result == null || result == DBNull.Value)
                            return "-1";

                        return Convert.ToInt32(result).ToString();
                    }
                };

                if (!_queue.TryEnqueue(item))
                    return StatusCode((int)HttpStatusCode.ServiceUnavailable, "Server busy - try again");

                _logger.LogInformation("Total item in queue: {count}", _queue.QueueCount);

                using (cancellationToken.Register(() => tcs.TrySetCanceled()))
                {
                    try
                    {
                        var utn = await tcs.Task.ConfigureAwait(false);
                        timer.Stop();
                        var result = new
                        {
                            RfId = rfId,
                            Utn = utn,
                            LatencyMs = timer.ElapsedMilliseconds
                        };
                        _logger.LogInformation($"RfId: {rfId}, Utn: {utn}, LatencyMs: {result.LatencyMs}");
                        // push to connected browser clients in real time
                        await _hub.Clients.All.SendAsync("ReceiveResponse", result);
                        return Ok(result);
                    }
                    catch (OperationCanceledException)
                    {
                        return StatusCode((int)HttpStatusCode.RequestTimeout, "Request cancelled");
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Worker failed to query DB");
                        return StatusCode((int)HttpStatusCode.InternalServerError, "Internal server error");
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to enqueue work item");
                return StatusCode((int)HttpStatusCode.InternalServerError, "Internal server error");
            }
        }        
    }
}
