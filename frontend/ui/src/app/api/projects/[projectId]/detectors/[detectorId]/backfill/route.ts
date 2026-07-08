import { NextRequest } from "next/server";
import { requireAuth, requireProjectAccess, errorResponse } from "@/lib/auth-helpers";
import { env } from "@/env";

const BACKEND_URL = process.env.BACKEND_INTERNAL_URL || "http://localhost:8000";
const INTERNAL_API_SECRET = env.INTERNAL_API_SECRET || "";
const MAX_BACKFILL_LIMIT = 1000;

type RouteParams = { params: Promise<{ projectId: string; detectorId: string }> };

function parseDate(value: unknown, field: string): Date | Response {
  if (typeof value !== "string" || value.trim().length === 0) {
    return errorResponse(`${field} must be an ISO datetime string`, 400);
  }
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) {
    return errorResponse(`${field} must be a valid ISO datetime string`, 400);
  }
  return date;
}

// POST /api/projects/[projectId]/detectors/[detectorId]/backfill
// Proxies to Python backend: POST /api/v1/internal/detector-backfill
export async function POST(req: NextRequest, { params }: RouteParams) {
  const authResult = await requireAuth();
  if (authResult.error) return authResult.error;
  const { user } = authResult;

  const { projectId, detectorId } = await params;
  const accessResult = await requireProjectAccess(user.id, projectId);
  if (accessResult.error) return accessResult.error;

  let body: unknown;
  try {
    body = await req.json();
  } catch {
    return errorResponse("Invalid JSON", 400);
  }

  if (body === null || typeof body !== "object" || Array.isArray(body)) {
    return errorResponse("Body must be a JSON object", 400);
  }

  const { startAfter, endBefore, limit } = body as Record<string, unknown>;
  const startDate = parseDate(startAfter, "startAfter");
  if (startDate instanceof Response) return startDate;
  const endDate = parseDate(endBefore, "endBefore");
  if (endDate instanceof Response) return endDate;
  if (endDate <= startDate) {
    return errorResponse("endBefore must be after startAfter", 400);
  }

  let resolvedLimit = 500;
  if (limit !== undefined) {
    if (
      typeof limit !== "number" ||
      !Number.isInteger(limit) ||
      limit < 1 ||
      limit > MAX_BACKFILL_LIMIT
    ) {
      return errorResponse(`limit must be an integer between 1 and ${MAX_BACKFILL_LIMIT}`, 400);
    }
    resolvedLimit = limit;
  }

  let response: Response;
  try {
    response = await fetch(`${BACKEND_URL}/api/v1/internal/detector-backfill`, {
      method: "POST",
      headers: {
        "X-Internal-Secret": INTERNAL_API_SECRET,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        projectId,
        detectorId,
        startAfter: startDate.toISOString(),
        endBefore: endDate.toISOString(),
        limit: resolvedLimit,
      }),
    });
  } catch (err) {
    console.error("[detector backfill proxy] fetch error:", err);
    return errorResponse("Failed to reach backend", 502);
  }

  const data: unknown = await response.json();
  return Response.json(data, { status: response.status });
}
