// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi, type MockInstance } from "vitest";
import { renderHook, waitFor } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import type { ReactNode } from "react";
import {
  useCreateDetector,
  useUpdateDetector,
  useDeleteDetector,
  useBackfillDetector,
} from "./use-detectors";

class FakeBroadcastChannel {
  static posted: unknown[] = [];
  constructor(public name: string) {}
  postMessage(data: unknown) {
    FakeBroadcastChannel.posted.push(data);
  }
  addEventListener() {}
  close() {}
}

afterEach(() => {
  FakeBroadcastChannel.posted = [];
  vi.unstubAllGlobals();
});

function setup() {
  vi.stubGlobal("BroadcastChannel", FakeBroadcastChannel);
  const fetchMock = vi.fn().mockResolvedValue({
    ok: true,
    status: 200,
    json: async () => ({ detector: { id: "det-1" } }),
  });
  vi.stubGlobal("fetch", fetchMock);
  const queryClient = new QueryClient();
  const invalidateSpy = vi.spyOn(queryClient, "invalidateQueries");
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
  );
  return { wrapper, invalidateSpy, fetchMock };
}

const expectNotified = (invalidateSpy: MockInstance) => {
  expect(invalidateSpy).toHaveBeenCalledWith({ queryKey: ["detectors"] });
  expect(FakeBroadcastChannel.posted).toEqual([{ type: "invalidate", queryKey: ["detectors"] }]);
};

const expectRunsNotified = (invalidateSpy: MockInstance) => {
  expect(invalidateSpy).toHaveBeenCalledWith({
    queryKey: ["detector-runs", "proj-1", "det-1"],
  });
  expect(FakeBroadcastChannel.posted).toEqual([
    { type: "invalidate", queryKey: ["detector-runs", "proj-1", "det-1"] },
  ]);
};

describe("detector mutations notify other tabs on success", () => {
  it("update: invalidates locally and broadcasts", async () => {
    const { wrapper, invalidateSpy } = setup();
    const { result } = renderHook(() => useUpdateDetector("proj-1", "det-1"), { wrapper });
    result.current.mutate({ enableRca: false });
    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expectNotified(invalidateSpy);
  });

  it("create: invalidates locally and broadcasts", async () => {
    const { wrapper, invalidateSpy } = setup();
    const { result } = renderHook(() => useCreateDetector("proj-1"), { wrapper });
    result.current.mutate({ name: "n", template: "t", prompt: "p", outputSchema: [] });
    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expectNotified(invalidateSpy);
  });

  it("delete: invalidates locally and broadcasts", async () => {
    const { wrapper, invalidateSpy } = setup();
    const { result } = renderHook(() => useDeleteDetector("proj-1"), { wrapper });
    result.current.mutate("det-1");
    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expectNotified(invalidateSpy);
  });

  it("backfill: posts the bounded window and invalidates detector runs", async () => {
    const { wrapper, invalidateSpy, fetchMock } = setup();
    fetchMock.mockResolvedValueOnce({
      ok: true,
      status: 200,
      json: async () => ({ considered: 3, enqueued: 2, skipped: 1, limit: 250 }),
    });
    const { result } = renderHook(() => useBackfillDetector("proj-1", "det-1"), { wrapper });

    result.current.mutate({
      startAfter: "2026-07-01T00:00:00.000Z",
      endBefore: "2026-07-08T00:00:00.000Z",
      limit: 250,
    });

    await waitFor(() => expect(result.current.isSuccess).toBe(true));
    expect(fetchMock).toHaveBeenCalledWith("/api/projects/proj-1/detectors/det-1/backfill", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        startAfter: "2026-07-01T00:00:00.000Z",
        endBefore: "2026-07-08T00:00:00.000Z",
        limit: 250,
      }),
    });
    expectRunsNotified(invalidateSpy);
  });
});
