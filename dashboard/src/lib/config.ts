// NEXT_PUBLIC_ values are copied into the browser bundle when the dashboard is
// built. Never put the admin token in one.

export const GATEWAY_URL = (process.env.NEXT_PUBLIC_GATEWAY_URL || "http://localhost:8000").replace(/\/+$/, "");

/** A public demo credential for the "pro" tier; it is meant to be visible. */
export const DEMO_API_KEY = process.env.NEXT_PUBLIC_DEMO_API_KEY || "demo-pro-key";
