namespace AudioGrpc.Server.Services;

/// <summary>
/// Periodically sweeps stale users (no signaling activity for
/// <see cref="CallStateManager.UserTtl"/>) and re-broadcasts the user list
/// when membership changes. Expired call offers are cleaned lazily in
/// <see cref="CallStateManager.GetOffer"/>.
/// </summary>
public class CallStateMaintenanceService : BackgroundService
{
    private static readonly TimeSpan SweepInterval = TimeSpan.FromSeconds(30);

    private readonly CallStateManager _state;
    private readonly ILogger<CallStateMaintenanceService> _logger;

    public CallStateMaintenanceService(CallStateManager state, ILogger<CallStateMaintenanceService> logger)
    {
        _state = state;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(SweepInterval);
        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                var removed = _state.SweepStaleUsers();
                if (removed.Count > 0)
                {
                    _logger.LogInformation("Swept {Count} stale user(s): {UserIds}",
                        removed.Count, string.Join(", ", removed));
                    await _state.BroadcastUserList();
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Application shutting down.
        }
    }
}