using System.Collections.Concurrent;

namespace SignalrThreadedApp
{    
    public sealed class WorkItem
    {
        public string Input { get; set; } = string.Empty;
        public TaskCompletionSource<string> Completion { get; set; } = null!;
        public CancellationToken CancellationToken { get; set; }

        // NEW: async delegate representing the actual work
        public Func<Task<string>> WorkFunc { get; set; } = null!;
    }

    public sealed class WorkQueue
    {
        private readonly BlockingCollection<WorkItem> _blockingQueue;
        private readonly Thread[] _workers;
        private volatile bool _running = true;
        private readonly ILogger _logger;

        public WorkQueue(int workerCount, int maxQueueSize, ILogger logger)
        {
            _logger = logger;
            _blockingQueue = new BlockingCollection<WorkItem>(boundedCapacity: maxQueueSize);
            _workers = new Thread[workerCount];

            for (int i = 0; i < workerCount; i++)
            {
                var t = new Thread(WorkerLoop)
                {
                    Name = $"WorkerThread-{i + 1}",
                    IsBackground = true
                };
                _workers[i] = t;
                t.Start();
            }

            _logger.LogInformation("Started {count} worker threads.", workerCount);
        }

        public int QueueCount => _blockingQueue.Count;

        public bool TryEnqueue(WorkItem item)
        {
            try
            {
                return _blockingQueue.TryAdd(item);
            }
            catch (InvalidOperationException)
            {
                return false;
            }
        }

        private void WorkerLoop()
        {
            try
            {
                foreach (var work in _blockingQueue.GetConsumingEnumerable())
                {
                    if (!_running) break;
                    
                    if (work.CancellationToken.IsCancellationRequested)
                    {
                        work.Completion.TrySetCanceled();
                        continue;
                    }

                    try
                    {
                        // Execute provided work function
                        var resultTask = work.WorkFunc();
                        resultTask.Wait(work.CancellationToken); // sync wait on dedicated worker thread

                        var result = resultTask.Result;

                        if (work.CancellationToken.IsCancellationRequested)
                            work.Completion.TrySetCanceled();
                        else
                            work.Completion.TrySetResult(result);
                    }
                    catch (OperationCanceledException)
                    {
                        work.Completion.TrySetCanceled();
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Error processing work item");
                        work.Completion.TrySetException(ex);
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Worker thread encountered an error");
            }
        }

        public void Stop()
        {
            _running = false;
            _blockingQueue.CompleteAdding();

            foreach (var t in _workers)
            {
                try
                {
                    if (!t.Join(2000))
                        _logger.LogWarning("Worker {name} did not exit in time.", t.Name);
                }
                catch (ThreadStateException tx) 
                {
                    _logger.LogError(tx, "Error stopping worker thread {name}", t.Name);
                }
            }
        }
    }
}

