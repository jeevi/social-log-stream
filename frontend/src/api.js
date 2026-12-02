// Base URL of the FastAPI backend. Override with REACT_APP_API_URL at build/start time.
export const API_BASE = process.env.REACT_APP_API_URL || 'http://localhost:8000';

// How often (ms) each panel refreshes.
export const STATS_POLL_MS = 2000;
export const CLUSTER_POLL_MS = 3000;
