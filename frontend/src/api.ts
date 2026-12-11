import type { JobRecord, JobStats, ReadinessResponse } from "./types";

const BASE = import.meta.env.VITE_API_BASE_URL ?? "";

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${BASE}${path}`, init);
  if (!res.ok) {
    let detail = `HTTP ${res.status}`;
    try {
      const body = await res.json();
      if (body?.detail) {
        detail = typeof body.detail === "string" ? body.detail : JSON.stringify(body.detail);
      }
    } catch {
      // ignore non-json error body
    }
    throw new Error(detail);
  }
  return res.json() as Promise<T>;
}

export const api = {
  getReady(): Promise<ReadinessResponse> {
    return request("/ready");
  },

  getStats(): Promise<JobStats> {
    return request("/api/v1/jobs/stats");
  },

  listJobs(statusFilter = "ALL"): Promise<{ total: number; items: JobRecord[] }> {
    const qs = statusFilter !== "ALL" ? `?status=${encodeURIComponent(statusFilter)}` : "";
    return request(`/api/v1/jobs${qs}`);
  },

  submitJob(payload: {
    task_type: string;
    payload: Record<string, unknown>;
    max_retries: number;
    retry_delay_seconds: number;
    idempotency_key?: string;
  }): Promise<{ job: JobRecord; deduplicated: boolean }> {
    const headers: Record<string, string> = { "Content-Type": "application/json" };
    if (payload.idempotency_key) {
      headers["Idempotency-Key"] = payload.idempotency_key;
    }
    return request("/api/v1/jobs", {
      method: "POST",
      headers,
      body: JSON.stringify({
        task_type: payload.task_type,
        payload: payload.payload,
        max_retries: payload.max_retries,
        retry_delay_seconds: payload.retry_delay_seconds,
      }),
    });
  },

  retryJob(jobId: string): Promise<JobRecord> {
    return request(`/api/v1/jobs/${encodeURIComponent(jobId)}/retry`, {
      method: "POST",
    });
  },
};
