import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import App from "./App";

const mockFetch = vi.fn();

describe("QueueLab Dashboard", () => {
  beforeEach(() => {
    mockFetch.mockReset();
    globalThis.fetch = mockFetch as unknown as typeof fetch;
  });

  it("renders job counters and validates invalid JSON payload", async () => {
    mockFetch.mockImplementation((input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes("/ready")) {
        return Promise.resolve(
          new Response(
            JSON.stringify({
              status: "ready",
              database_ready: true,
              redis_ready: true,
              queue_depths: { pending: 1, processing: 0, retry_scheduled: 0, dead_letter: 0 },
              timestamp: new Date().toISOString(),
            })
          )
        );
      }
      if (url.includes("/stats")) {
        return Promise.resolve(
          new Response(
            JSON.stringify({
              total_jobs: 4,
              pending_jobs: 1,
              processing_jobs: 1,
              completed_jobs: 2,
              failed_jobs: 0,
              queue_depths: { pending: 1, processing: 1, retry_scheduled: 0, dead_letter: 0 },
            })
          )
        );
      }
      return Promise.resolve(new Response(JSON.stringify({ total: 0, items: [] })));
    });

    render(<App />);

    await waitFor(() => {
      expect(screen.getByText("QueueLab")).toBeInTheDocument();
      expect(screen.getByText("4")).toBeInTheDocument();
    });

    const payloadBox = document.querySelector("textarea")!;
    fireEvent.change(payloadBox, { target: { value: "{invalid json" } });
    fireEvent.click(screen.getByRole("button", { name: /Enqueue Job/i }));

    await waitFor(() => {
      expect(screen.getByText("Payload must be valid JSON.")).toBeInTheDocument();
    });
  });
});
