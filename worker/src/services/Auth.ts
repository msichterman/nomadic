/**
 * Web-Crypto authentication & webhook signature verification for Nomadic.
 * Works natively in workerd V8 isolates with zero Node.js dependencies.
 */

export function timingSafeEqual(a: string, b: string): boolean {
  const enc = new TextEncoder();
  const ab = enc.encode(a);
  const bb = enc.encode(b);
  if (ab.length !== bb.length) return false;
  let diff = 0;
  for (let i = 0; i < ab.length; i++) {
    diff |= ab[i]! ^ bb[i]!;
  }
  return diff === 0;
}

/**
 * Verifies Bearer token (Authorization header or ?token= for WebSockets).
 * If `expectedToken` is unset, auth is open (for zero-config local dev).
 */
export function verifyBearerToken(request: Request, expectedToken?: string): boolean {
  if (!expectedToken) return true;
  const authHeader = request.headers.get("authorization") ?? "";
  if (authHeader.startsWith("Bearer ")) {
    return timingSafeEqual(authHeader.slice(7).trim(), expectedToken);
  }
  const url = new URL(request.url);
  const queryToken = url.searchParams.get("token");
  if (queryToken) {
    return timingSafeEqual(queryToken, expectedToken);
  }
  return false;
}

/**
 * Verifies an HMAC-SHA256 webhook signature (supports Slack `v0=<hex>` or raw `<hex>`).
 */
export async function verifyHmacSha256(
  secret: string,
  payload: string,
  signatureHeader: string,
): Promise<boolean> {
  const enc = new TextEncoder();
  const key = await crypto.subtle.importKey(
    "raw",
    enc.encode(secret),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"],
  );
  const sigBuf = await crypto.subtle.sign("HMAC", key, enc.encode(payload));
  const expectedHex = Array.from(new Uint8Array(sigBuf))
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
  const provided = signatureHeader.replace(/^(v0=|sha256=)/i, "").trim().toLowerCase();
  return timingSafeEqual(expectedHex, provided);
}
