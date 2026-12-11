export type JobStatus = "PENDING" | "PROCESSING" | "COMPLETED" | "FAILED";

export interface JobExecutionLog {
  id: number;
  attempt_number: number;
  worker_id: string;
  outcome: string;
  duration_ms: number;
  error_message: string | null;
  created_at: string;
}

export interface JobRecord {
  id: string;
  task_type: string;
  payload: Record<string, unknown>;
  idempotency_key: string | null;
  status: JobStatus;
  attempt_count: number;
  max_retries: number;
  retry_delay_seconds: number;
  next_retry_at: string | null;
  result: Record<string, unknown> | null;
  error_message: string | null;
  worker_id: string | null;
  created_at: string;
  updated_at: string;
  started_at: string | null;
  completed_at: string | null;
  execution_logs: JobExecutionLog[];
}

export interface JobStats {
  total_jobs: number;
  pending_jobs: number;
  processing_jobs: number;
  completed_jobs: number;
  failed_jobs: number;
  queue_depths: {
    pending: number;
    processing: number;
    retry_scheduled: number;
    dead_letter: number;
  };
}

export interface ReadinessResponse {
  status: string;
  database_ready: boolean;
  redis_ready: boolean;
  queue_depths: Record<string, number>;
  timestamp: string;
}
