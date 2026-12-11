import { FormEvent, useCallback, useEffect, useRef, useState } from "react";
import {
  Activity,
  CheckCircle2,
  Clock,
  Layers,
  Loader2,
  RefreshCw,
  RotateCcw,
  Send,
  XCircle,
} from "lucide-react";
import { api } from "./api";
import type { JobRecord, JobStats, JobStatus, ReadinessResponse } from "./types";

const TASK_DEFAULTS: Record<string, string> = {
  email_digest: '{\n  "recipient": "eng-team@example.com",\n  "items": ["build_ok", "latency_ok"],\n  "delay_ms": 80\n}',
  report_export: '{\n  "report_name": "daily_throughput",\n  "rows": 420,\n  "format": "csv",\n  "delay_ms": 100\n}',
  webhook_dispatch: '{\n  "target_url": "https://hooks.internal/ops",\n  "force_fail": false\n}',
  data_transform: '{\n  "records": ["alpha", "beta", "gamma"]\n}',
  flaky_task: '{\n  "fail_attempts": 2,\n  "delay_ms": 50\n}',
};

const STATUS_BADGE: Record<JobStatus, string> = {
  PENDING: "border-amber-500/40 bg-amber-500/10 text-amber-300",
  PROCESSING: "border-sky-500/40 bg-sky-500/10 text-sky-300",
  COMPLETED: "border-emerald-500/40 bg-emerald-500/10 text-emerald-300",
  FAILED: "border-red-500/40 bg-red-500/10 text-red-300",
};

export function App() {
  const [stats, setStats] = useState<JobStats | null>(null);
  const [readiness, setReadiness] = useState<ReadinessResponse | null>(null);
  const [jobs, setJobs] = useState<JobRecord[]>([]);
  const [statusFilter, setStatusFilter] = useState("ALL");
  const [selectedJob, setSelectedJob] = useState<JobRecord | null>(null);
  const selectedJobIdRef = useRef<string | null>(null);
  selectedJobIdRef.current = selectedJob?.id ?? null;

  const [taskType, setTaskType] = useState("email_digest");
  const [payloadText, setPayloadText] = useState(TASK_DEFAULTS.email_digest);
  const [maxRetries, setMaxRetries] = useState(3);
  const [retryDelay, setRetryDelay] = useState(2);
  const [idempotencyKey, setIdempotencyKey] = useState("");

  const [submitting, setSubmitting] = useState(false);
  const [notice, setNotice] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  const refresh = useCallback(async () => {
    try {
      const [s, r, list] = await Promise.all([
        api.getStats(),
        api.getReady(),
        api.listJobs(statusFilter),
      ]);
      setStats(s);
      setReadiness(r);
      setJobs(list.items);
      if (selectedJobIdRef.current) {
        const updated = list.items.find((item) => item.id === selectedJobIdRef.current);
        if (updated) setSelectedJob(updated);
      }
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Failed to load QueueLab telemetry.");
    }
  }, [statusFilter]);

  useEffect(() => {
    void refresh();
    const timer = window.setInterval(() => void refresh(), 2500);
    return () => window.clearInterval(timer);
  }, [refresh]);

  const handleTaskChange = (nextType: string) => {
    setTaskType(nextType);
    setPayloadText(TASK_DEFAULTS[nextType] ?? "{}");
  };

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    setError(null);
    setNotice(null);
    let parsedPayload: Record<string, unknown>;
    try {
      parsedPayload = JSON.parse(payloadText);
    } catch {
      setError("Payload must be valid JSON.");
      return;
    }

    setSubmitting(true);
    try {
      const res = await api.submitJob({
        task_type: taskType,
        payload: parsedPayload,
        max_retries: maxRetries,
        retry_delay_seconds: retryDelay,
        idempotency_key: idempotencyKey.trim() || undefined,
      });
      setNotice(
        res.deduplicated
          ? `Deduplicated via Idempotency-Key -> existing job ${res.job.id} (${res.job.status})`
          : `Enqueued job ${res.job.id} (${res.job.status})`
      );
      setSelectedJob(res.job);
      await refresh();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Job submission failed.");
    } finally {
      setSubmitting(false);
    }
  };

  const handleManualRetry = async (jobId: string) => {
    setError(null);
    try {
      const updated = await api.retryJob(jobId);
      setSelectedJob(updated);
      setNotice(`Manually re-queued failed job ${jobId}`);
      await refresh();
    } catch (err) {
      setError(err instanceof Error ? err.message : "Retry failed.");
    }
  };

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100">
      <header className="border-b border-slate-800 bg-slate-900/80 px-6 py-4">
        <div className="mx-auto flex max-w-7xl flex-wrap items-center justify-between gap-4">
          <div className="flex items-center gap-3">
            <div className="flex h-9 w-9 items-center justify-center rounded-lg border border-sky-500/40 bg-sky-500/15 text-sky-400">
              <Layers className="h-5 w-5" />
            </div>
            <div>
              <h1 className="text-lg font-bold tracking-tight text-white">QueueLab</h1>
              <p className="text-xs text-slate-400">
                Distributed Asynchronous Job Processing Console
              </p>
            </div>
          </div>

          <div className="flex flex-wrap items-center gap-2 font-mono text-xs">
            <span
              className={`rounded border px-2.5 py-1 ${
                readiness?.database_ready
                  ? "border-emerald-500/40 bg-emerald-500/10 text-emerald-300"
                  : "border-red-500/40 bg-red-500/10 text-red-300"
              }`}
            >
              POSTGRES: {readiness?.database_ready ? "READY" : "OFFLINE"}
            </span>
            <span
              className={`rounded border px-2.5 py-1 ${
                readiness?.redis_ready
                  ? "border-emerald-500/40 bg-emerald-500/10 text-emerald-300"
                  : "border-red-500/40 bg-red-500/10 text-red-300"
              }`}
            >
              REDIS: {readiness?.redis_ready ? "READY" : "OFFLINE"}
            </span>
            <button
              type="button"
              onClick={() => void refresh()}
              className="inline-flex items-center gap-1 rounded border border-slate-700 bg-slate-800 px-2.5 py-1 text-slate-200 hover:border-sky-500"
            >
              <RefreshCw className="h-3.5 w-3.5" />
              Refresh
            </button>
          </div>
        </div>
      </header>

      <main className="mx-auto max-w-7xl space-y-6 p-6">
        {error && (
          <div className="rounded-lg border border-red-500/40 bg-red-500/10 px-4 py-3 text-xs text-red-300">
            {error}
          </div>
        )}
        {notice && (
          <div className="rounded-lg border border-sky-500/40 bg-sky-500/10 px-4 py-3 font-mono text-xs text-sky-300">
            {notice}
          </div>
        )}

        {/* KPI Cards */}
        <section className="grid grid-cols-2 gap-4 md:grid-cols-5">
          <div className="rounded-xl border border-slate-800 bg-slate-900 p-4">
            <div className="flex items-center justify-between text-xs text-slate-400">
              <span>TOTAL JOBS</span>
              <Activity className="h-4 w-4 text-sky-400" />
            </div>
            <div className="mt-2 font-mono text-2xl font-bold text-white">
              {stats?.total_jobs ?? 0}
            </div>
          </div>

          <div className="rounded-xl border border-amber-500/30 bg-slate-900 p-4">
            <div className="flex items-center justify-between text-xs text-amber-300">
              <span>PENDING</span>
              <Clock className="h-4 w-4 text-amber-400" />
            </div>
            <div className="mt-2 font-mono text-2xl font-bold text-amber-300">
              {stats?.pending_jobs ?? 0}
            </div>
          </div>

          <div className="rounded-xl border border-sky-500/30 bg-slate-900 p-4">
            <div className="flex items-center justify-between text-xs text-sky-300">
              <span>PROCESSING</span>
              <Loader2 className="h-4 w-4 text-sky-400" />
            </div>
            <div className="mt-2 font-mono text-2xl font-bold text-sky-300">
              {stats?.processing_jobs ?? 0}
            </div>
          </div>

          <div className="rounded-xl border border-emerald-500/30 bg-slate-900 p-4">
            <div className="flex items-center justify-between text-xs text-emerald-300">
              <span>COMPLETED</span>
              <CheckCircle2 className="h-4 w-4 text-emerald-400" />
            </div>
            <div className="mt-2 font-mono text-2xl font-bold text-emerald-400">
              {stats?.completed_jobs ?? 0}
            </div>
          </div>

          <div className="rounded-xl border border-red-500/30 bg-slate-900 p-4">
            <div className="flex items-center justify-between text-xs text-red-300">
              <span>FAILED</span>
              <XCircle className="h-4 w-4 text-red-400" />
            </div>
            <div className="mt-2 font-mono text-2xl font-bold text-red-400">
              {stats?.failed_jobs ?? 0}
            </div>
          </div>
        </section>

        {/* Submission + Execution History */}
        <section className="grid grid-cols-1 gap-6 lg:grid-cols-3">
          <form
            onSubmit={handleSubmit}
            className="space-y-4 rounded-xl border border-slate-800 bg-slate-900 p-5"
          >
            <h2 className="text-sm font-semibold uppercase tracking-wider text-slate-200">
              Submit Background Job
            </h2>

            <div>
              <label className="mb-1 block text-xs text-slate-400">Task Type</label>
              <select
                value={taskType}
                onChange={(e) => handleTaskChange(e.target.value)}
                className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-xs text-slate-100"
              >
                <option value="email_digest">email_digest</option>
                <option value="report_export">report_export</option>
                <option value="webhook_dispatch">webhook_dispatch</option>
                <option value="data_transform">data_transform</option>
                <option value="flaky_task">flaky_task (retry demo)</option>
              </select>
            </div>

            <div>
              <label className="mb-1 block text-xs text-slate-400">JSON Payload</label>
              <textarea
                rows={5}
                value={payloadText}
                onChange={(e) => setPayloadText(e.target.value)}
                className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-xs text-slate-100"
              />
            </div>

            <div className="grid grid-cols-2 gap-3">
              <div>
                <label className="mb-1 block text-xs text-slate-400">Max Retries</label>
                <input
                  type="number"
                  min={0}
                  max={10}
                  value={maxRetries}
                  onChange={(e) => setMaxRetries(Number(e.target.value))}
                  className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-xs text-slate-100"
                />
              </div>
              <div>
                <label className="mb-1 block text-xs text-slate-400">Base Delay (s)</label>
                <input
                  type="number"
                  min={1}
                  max={300}
                  value={retryDelay}
                  onChange={(e) => setRetryDelay(Number(e.target.value))}
                  className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-xs text-slate-100"
                />
              </div>
            </div>

            <div>
              <label className="mb-1 block text-xs text-slate-400">
                Idempotency-Key (optional)
              </label>
              <input
                type="text"
                value={idempotencyKey}
                onChange={(e) => setIdempotencyKey(e.target.value)}
                placeholder="e.g. order-digest-2026-01"
                className="w-full rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-xs text-slate-100"
              />
            </div>

            <button
              type="submit"
              disabled={submitting}
              className="flex w-full items-center justify-center gap-2 rounded-lg bg-sky-600 px-4 py-2.5 text-xs font-semibold text-white hover:bg-sky-500 disabled:opacity-50"
            >
              <Send className="h-3.5 w-3.5" />
              {submitting ? "Submitting..." : "Enqueue Job"}
            </button>

            <div className="border-t border-slate-800 pt-3 font-mono text-[11px] text-slate-400">
              Redis Queue Depths: pending={stats?.queue_depths.pending ?? 0} | processing=
              {stats?.queue_depths.processing ?? 0} | retry={stats?.queue_depths.retry_scheduled ?? 0} | dlq=
              {stats?.queue_depths.dead_letter ?? 0}
            </div>
          </form>

          <div className="space-y-4 lg:col-span-2">
            <div className="rounded-xl border border-slate-800 bg-slate-900 p-5">
              <div className="mb-4 flex flex-wrap items-center justify-between gap-2">
                <h2 className="text-sm font-semibold uppercase tracking-wider text-slate-200">
                  Job Execution History
                </h2>
                <select
                  value={statusFilter}
                  onChange={(e) => setStatusFilter(e.target.value)}
                  className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 font-mono text-xs text-slate-100"
                >
                  <option value="ALL">ALL STATUSES</option>
                  <option value="PENDING">PENDING</option>
                  <option value="PROCESSING">PROCESSING</option>
                  <option value="COMPLETED">COMPLETED</option>
                  <option value="FAILED">FAILED</option>
                </select>
              </div>

              {jobs.length === 0 ? (
                <div className="rounded-lg border border-dashed border-slate-700 py-10 text-center text-xs text-slate-400">
                  No jobs submitted yet. Enqueue a task using the form on the left.
                </div>
              ) : (
                <div className="overflow-x-auto">
                  <table className="w-full text-left font-mono text-xs">
                    <thead className="border-b border-slate-800 text-slate-400">
                      <tr>
                        <th className="py-2">JOB ID</th>
                        <th className="py-2">TASK</th>
                        <th className="py-2">STATUS</th>
                        <th className="py-2">ATTEMPTS</th>
                        <th className="py-2">ACTION</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-slate-800/70">
                      {jobs.map((job) => (
                        <tr
                          key={job.id}
                          onClick={() => setSelectedJob(job)}
                          className={`cursor-pointer hover:bg-slate-800/50 ${
                            selectedJob?.id === job.id ? "bg-slate-800/40" : ""
                          }`}
                        >
                          <td className="py-2.5 text-sky-300">{job.id.slice(0, 8)}...</td>
                          <td className="py-2.5 text-white">{job.task_type}</td>
                          <td className="py-2.5">
                            <span
                              className={`rounded border px-2 py-0.5 text-[10px] ${
                                STATUS_BADGE[job.status]
                              }`}
                            >
                              {job.status}
                            </span>
                          </td>
                          <td className="py-2.5 text-slate-300">
                            {job.attempt_count}/{job.max_retries + 1}
                          </td>
                          <td className="py-2.5">
                            {job.status === "FAILED" && (
                              <button
                                type="button"
                                onClick={(ev) => {
                                  ev.stopPropagation();
                                  void handleManualRetry(job.id);
                                }}
                                className="inline-flex items-center gap-1 rounded border border-amber-500/40 bg-amber-500/15 px-2 py-0.5 text-[10px] text-amber-300 hover:bg-amber-500/25"
                              >
                                <RotateCcw className="h-3 w-3" /> Retry
                              </button>
                            )}
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </div>

            {selectedJob && (
              <div className="rounded-xl border border-slate-800 bg-slate-900 p-5 text-xs">
                <div className="mb-2 flex flex-wrap items-center justify-between gap-2">
                  <span className="font-mono font-semibold text-white">
                    Selected Job: {selectedJob.id}
                  </span>
                  <span className={`rounded border px-2 py-0.5 font-mono text-[10px] ${STATUS_BADGE[selectedJob.status]}`}>
                    {selectedJob.status}
                  </span>
                </div>
                {selectedJob.error_message && (
                  <p className="mb-2 rounded bg-red-500/10 px-3 py-2 font-mono text-red-300">
                    Error: {selectedJob.error_message}
                  </p>
                )}
                {selectedJob.result && (
                  <pre className="mb-3 overflow-x-auto rounded bg-slate-950 p-3 font-mono text-[11px] text-emerald-300">
                    {JSON.stringify(selectedJob.result, null, 2)}
                  </pre>
                )}
                <h3 className="mb-2 font-semibold uppercase tracking-wider text-slate-400">
                  Attempt Audit Trail ({selectedJob.execution_logs.length})
                </h3>
                <div className="space-y-1.5 font-mono text-[11px]">
                  {selectedJob.execution_logs.map((log) => (
                    <div
                      key={log.id}
                      className="flex flex-wrap items-center justify-between gap-2 rounded bg-slate-950 px-3 py-1.5"
                    >
                      <span>
                        Attempt #{log.attempt_number} • {log.outcome}
                      </span>
                      <span className="text-slate-400">
                        {log.worker_id} • {log.duration_ms.toFixed(1)} ms
                      </span>
                    </div>
                  ))}
                </div>
              </div>
            )}
          </div>
        </section>
      </main>
    </div>
  );
}

export default App;
