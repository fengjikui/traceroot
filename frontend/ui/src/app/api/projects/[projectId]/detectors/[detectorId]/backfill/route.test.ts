import { describe, it, expect, vi, beforeEach } from "vitest";

vi.mock("next/server", () => ({ NextRequest: class {} }));

vi.mock("@/env", () => ({ env: { INTERNAL_API_SECRET: "test-secret" } }));

const requireAuthMock = vi.fn();
const requireProjectAccessMock = vi.fn();
vi.mock("@/lib/auth-helpers", () => ({
  requireAuth: (...args: unknown[]) => requireAuthMock(...args),
  requireProjectAccess: (...args: unknown[]) => requireProjectAccessMock(...args),
  errorResponse: (msg: string, status: number) => Response.json({ error: msg }, { status }),
}));

import { POST } from "./route";

const backendFetchMock = vi.fn();
vi.stubGlobal("fetch", backendFetchMock);

function makeRequest(body: unknown) {
  return { json: async () => body } as unknown as Parameters<typeof POST>[0];
}

function makeParams() {
  return { params: Promise.resolve({ projectId: "proj-1", detectorId: "det-1" }) };
}

function backendResponse(body: unknown, status = 200) {
  return { status, json: async () => body };
}

const validBody = {
  startAfter: "2026-07-01T00:00:00Z",
  endBefore: "2026-07-08T00:00:00Z",
  limit: 250,
};

beforeEach(() => {
  requireAuthMock.mockReset();
  requireProjectAccessMock.mockReset();
  backendFetchMock.mockReset();
  requireAuthMock.mockResolvedValue({ user: { id: "user-1" } });
  requireProjectAccessMock.mockResolvedValue({});
});

describe("POST .../detectors/[detectorId]/backfill", () => {
  it("returns the auth error when unauthenticated", async () => {
    requireAuthMock.mockResolvedValue({
      error: Response.json({ error: "Unauthorized" }, { status: 401 }),
    });

    const res = await POST(makeRequest(validBody), makeParams());

    expect(res.status).toBe(401);
    expect(backendFetchMock).not.toHaveBeenCalled();
  });

  it("returns the access error when the user lacks project access", async () => {
    requireProjectAccessMock.mockResolvedValue({
      error: Response.json({ error: "Forbidden" }, { status: 403 }),
    });

    const res = await POST(makeRequest(validBody), makeParams());

    expect(res.status).toBe(403);
    expect(backendFetchMock).not.toHaveBeenCalled();
  });

  it("rejects invalid date windows before proxying", async () => {
    let res = await POST(makeRequest({ ...validBody, startAfter: "nope" }), makeParams());
    expect(res.status).toBe(400);

    res = await POST(
      makeRequest({
        ...validBody,
        startAfter: "2026-07-08T00:00:00Z",
        endBefore: "2026-07-01T00:00:00Z",
      }),
      makeParams(),
    );
    expect(res.status).toBe(400);
    expect(backendFetchMock).not.toHaveBeenCalled();
  });

  it("rejects out-of-range limits", async () => {
    const res = await POST(makeRequest({ ...validBody, limit: 1001 }), makeParams());

    expect(res.status).toBe(400);
    expect(backendFetchMock).not.toHaveBeenCalled();
  });

  it("returns 502 when the backend is unreachable", async () => {
    backendFetchMock.mockRejectedValue(new Error("ECONNREFUSED"));

    const res = await POST(makeRequest(validBody), makeParams());

    expect(res.status).toBe(502);
  });

  it("proxies a bounded detector backfill request to the backend", async () => {
    backendFetchMock.mockResolvedValue(
      backendResponse({ considered: 3, enqueued: 2, skipped: 1, limit: 250 }),
    );

    const res = await POST(makeRequest(validBody), makeParams());
    const body = await res.json();

    expect(res.status).toBe(200);
    expect(body).toEqual({ considered: 3, enqueued: 2, skipped: 1, limit: 250 });
    expect(backendFetchMock).toHaveBeenCalledTimes(1);
    expect(backendFetchMock.mock.calls[0][0]).toBe(
      "http://localhost:8000/api/v1/internal/detector-backfill",
    );
    expect(backendFetchMock.mock.calls[0][1]).toMatchObject({
      method: "POST",
      headers: {
        "X-Internal-Secret": "test-secret",
        "Content-Type": "application/json",
      },
    });
    expect(JSON.parse(backendFetchMock.mock.calls[0][1].body)).toEqual({
      projectId: "proj-1",
      detectorId: "det-1",
      startAfter: "2026-07-01T00:00:00.000Z",
      endBefore: "2026-07-08T00:00:00.000Z",
      limit: 250,
    });
  });

  it("defaults limit to 500 when omitted", async () => {
    backendFetchMock.mockResolvedValue(backendResponse({ considered: 0, enqueued: 0, skipped: 0 }));

    await POST(
      makeRequest({
        startAfter: validBody.startAfter,
        endBefore: validBody.endBefore,
      }),
      makeParams(),
    );

    expect(JSON.parse(backendFetchMock.mock.calls[0][1].body).limit).toBe(500);
  });
});
