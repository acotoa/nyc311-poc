"""GET con reintentos y backoff exponencial."""
import time
import logging
import requests

log = logging.getLogger(__name__)


class NonJsonResponse(RuntimeError):
    pass


def get_json(url: str, params: dict | None = None, headers: dict | None = None,
             retries: int = 6, timeout: int = 180):
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            r = requests.get(url, params=params, headers=headers, timeout=timeout)
            if r.status_code in (429, 500, 502, 503, 504):
                raise requests.HTTPError(f"HTTP {r.status_code}", response=r)
            r.raise_for_status()
            try:
                return r.json()
            except ValueError:
                # Respuesta 200 pero no JSON (p. ej. página HTML de error): no se reintenta.
                raise NonJsonResponse(
                    f"{url} respondió HTTP {r.status_code} sin JSON: {r.text[:300]!r}") from None
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as e:
            last_err = e
            wait = min(5 * 2 ** (attempt - 1), 90)   # 5, 10, 20, 40, 80, 90 s
            log.warning("Intento %s/%s falló (%s). Reintento en %ss", attempt, retries, e, wait)
            time.sleep(wait)
    raise RuntimeError(f"GET {url} falló tras {retries} intentos: {last_err}")
