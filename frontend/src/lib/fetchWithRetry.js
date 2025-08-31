export async function fetchWithRetry(url, options = {}, retries = 2, backoffMs = 300) {
  try {
    const c = new AbortController();
    const id = setTimeout(() => c.abort(), options.timeout ?? 3000);
    const res = await fetch(url, { ...options, signal: c.signal });
    clearTimeout(id);
    return res;
  } catch (err) {
    if (retries <= 0) throw err;
    await new Promise(r => setTimeout(r, backoffMs));
    return fetchWithRetry(url, options, retries - 1, backoffMs * 2);
  }
}
