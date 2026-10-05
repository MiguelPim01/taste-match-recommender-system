import { useCallback, useEffect, useState } from "react";

import { api, errorMessage, type LoadStatus } from "../api";
import { formatInteger, formatStars, plural } from "../format";

/** Test tool for the dashboard: the backend publishes interactions from random Yelp profiles until stopped. */
export function LoadTest() {
  const [status, setStatus] = useState<LoadStatus | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const refresh = useCallback(() => {
    api.loadStatus().then((value) => {
      setStatus(value);
      setError(null);
    }, (reason) => setError(errorMessage(reason)));
  }, []);

  useEffect(refresh, [refresh]);
  // Another tab may have started it, and it stops by itself at the time limit, so poll while it runs.
  useEffect(() => {
    if (!status?.running) return;
    const timer = window.setInterval(refresh, 1000);
    return () => window.clearInterval(timer);
  }, [status?.running, refresh]);

  async function toggle() {
    setBusy(true);
    try {
      setStatus(await (status?.running ? api.stopLoad() : api.startLoad()));
      setError(null);
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setBusy(false);
    }
  }

  const rate = status?.events_per_second ?? 20;
  return (
    <div className="load-test">
      <button className={status?.running ? "button button-quiet" : "button"} onClick={toggle} disabled={!status || busy}>
        {status?.running ? "Parar a simulação" : `Simular ${rate} interações por segundo`}
      </button>
      <p className={error ? "step step-error" : "step"} role="status">
        {error ?? (status && <LoadText status={status} />)}
      </p>
    </div>
  );
}

function LoadText({ status }: { status: LoadStatus }) {
  const minutes = Math.round(status.max_seconds / 60);
  if (!status.started_at) {
    return <>Visualizações, notas e comentários de perfis do Yelp sorteados em restaurantes sorteados. Para sozinha depois de {minutes} minutos.</>;
  }
  const seconds = Math.round(status.elapsed_s);
  const measured = status.elapsed_s > 0 ? status.published / status.elapsed_s : 0;
  return (
    <>
      {status.running ? "Publicando: " : "Última simulação: "}
      {plural(status.published, "evento", "eventos")} em {formatInteger(seconds)} s
      {status.running && seconds > 0 && ` (${formatStars(measured)} por segundo)`}.
      {status.failed > 0 && ` ${plural(status.failed, "falhou", "falharam")}: ${status.last_error}.`}
      {status.running && ` Para sozinha em ${formatInteger(Math.max(0, status.max_seconds - seconds))} s.`}
    </>
  );
}
